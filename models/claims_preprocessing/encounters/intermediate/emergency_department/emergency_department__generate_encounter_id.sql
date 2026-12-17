{{ config(
     enabled = var('claims_preprocessing_enabled', var('claims_enabled', var('tuva_marts_enabled', False))) | as_bool
   )
}}

with claim_start_end as (
  select
    claim_id,
    patient_data_source_id,
    min(start_date) as start_date,
    max(end_date) as end_date
  from {{ ref('encounters__stg_medical_claim') }}
  group by claim_id, patient_data_source_id
)

, base as (
  select
    enc.claim_id,
    enc.patient_data_source_id,
    c.start_date,
    c.end_date,
    max(nullif(trim(enc.facility_id), '')) as facility_id,
    max(enc.discharge_disposition_code) as discharge_disposition_code
  from {{ ref('encounters__stg_medical_claim') }} enc
  inner join claim_start_end c 
    on enc.claim_id = c.claim_id
    and c.patient_data_source_id = enc.patient_data_source_id
  where
    enc.service_category_2 = 'emergency department' --both inst and prof
  group by
    enc.claim_id,
    enc.patient_data_source_id,
    c.start_date,
    c.end_date
)

/* AN-4250: Impute NULL facility_id on ED claims when a unique facility NPI exists
for the same patient on overlapping dates, or within +/- 1 day when no same-date
facility claim exists. Leave NULL when 2+ facility NPIs qualify; mark all-NULL days
so same-date NULL-only claims still group into one ED encounter without a fake NPI. */
, same_date_facility as (
  select
    a.claim_id,
    a.patient_data_source_id,
    count(distinct b.facility_id) as n_same_date_npi,
    min(b.facility_id) as same_date_npi
  from base as a
  inner join base as b
    on b.patient_data_source_id = a.patient_data_source_id
    and b.facility_id is not null
    and b.start_date <= a.end_date
    and b.end_date >= a.start_date
  where a.facility_id is null
  group by
    a.claim_id,
    a.patient_data_source_id
)

, near_date_facility as (
  select
    a.claim_id,
    a.patient_data_source_id,
    count(distinct b.facility_id) as n_near_npi,
    min(b.facility_id) as near_npi
  from base as a
  inner join base as b
    on b.patient_data_source_id = a.patient_data_source_id
    and b.facility_id is not null
    and b.start_date <= {{ dbt.dateadd(datepart='day', interval=1, from_date_or_timestamp='a.end_date') }}
    and b.end_date >= {{ dbt.dateadd(datepart='day', interval=-1, from_date_or_timestamp='a.start_date') }}
  where a.facility_id is null
  group by
    a.claim_id,
    a.patient_data_source_id
)

, base_imputed as (
  select
    e.claim_id,
    e.patient_data_source_id,
    e.start_date,
    e.end_date,
    e.discharge_disposition_code,
    case
      when e.facility_id is not null then e.facility_id
      when s.n_same_date_npi = 1 then s.same_date_npi
      when coalesce(s.n_same_date_npi, 0) = 0 and n.n_near_npi = 1 then n.near_npi
      else null
    end as facility_id,
    case
      when e.facility_id is null
        and (
          s.n_same_date_npi = 1
          or (coalesce(s.n_same_date_npi, 0) = 0 and n.n_near_npi = 1)
        )
      then 1
      else 0
    end as facility_id_imputed_flag,
    case
      when e.facility_id is null
        and coalesce(s.n_same_date_npi, 0) = 0
        and coalesce(n.n_near_npi, 0) = 0
      then 1
      else 0
    end as is_all_null_day
  from base as e
  left join same_date_facility as s
    on s.claim_id = e.claim_id
    and s.patient_data_source_id = e.patient_data_source_id
  left join near_date_facility as n
    on n.claim_id = e.claim_id
    and n.patient_data_source_id = e.patient_data_source_id
)

, add_row_num as (
  select
    patient_data_source_id,
    claim_id,
    start_date,
    end_date,
    discharge_disposition_code,
    facility_id,
    facility_id_imputed_flag,
    is_all_null_day,
    row_number() over (partition by patient_data_source_id order by end_date, start_date, claim_id) as row_num
  from base_imputed
)

, check_for_merges_with_larger_row_num as (
  select
    aa.patient_data_source_id,
    aa.claim_id as claim_id_a,
    bb.claim_id as claim_id_b,
    aa.row_num as row_num_a,
    bb.row_num as row_num_b,
    case
      when aa.end_date = bb.end_date and aa.facility_id = bb.facility_id then 1
      when {{ dbt.dateadd(datepart= 'day', interval=1, from_date_or_timestamp='aa.end_date') }} = bb.start_date
        and aa.facility_id = bb.facility_id
        and aa.discharge_disposition_code = '30' then 1
      when aa.end_date <> bb.end_date
        and aa.end_date >= bb.start_date
        and aa.facility_id = bb.facility_id then 1
      when aa.is_all_null_day = 1
        and bb.is_all_null_day = 1
        and aa.end_date >= bb.start_date then 1
      else 0
    end as merge_flag
  from add_row_num as aa
  inner join add_row_num as bb
    on aa.patient_data_source_id = bb.patient_data_source_id
    and aa.row_num < bb.row_num
    and aa.claim_id <> bb.claim_id
)

, merges_with_larger_row_num as (
  select
      patient_data_source_id
    , claim_id_a
    , claim_id_b
    , row_num_a
    , row_num_b
    , merge_flag
  from check_for_merges_with_larger_row_num
  where merge_flag = 1
)

, claim_ids_that_merge_with_larger_row_num as (
  select distinct
      claim_id_a as claim_id
  from merges_with_larger_row_num
)

, claim_ids_having_a_smaller_row_num_merging_with_a_larger_row_num as (
  select distinct
      aa.claim_id as claim_id
  from add_row_num as aa
  inner join merges_with_larger_row_num as bb
    on aa.patient_data_source_id = bb.patient_data_source_id
    and bb.row_num_a < aa.row_num
    and bb.row_num_b > aa.row_num
)

, close_flags as (
  select
      aa.patient_data_source_id
    , aa.claim_id
    , aa.start_date
    , aa.end_date
    , aa.discharge_disposition_code
    , aa.facility_id
    , aa.facility_id_imputed_flag
    , aa.row_num
    , case
        when bb.claim_id is null
          and cc.claim_id is null then 1
        else 0
      end as close_flag
  from add_row_num as aa
  left join claim_ids_that_merge_with_larger_row_num as bb
    on aa.claim_id = bb.claim_id
  left join claim_ids_having_a_smaller_row_num_merging_with_a_larger_row_num as cc
    on aa.claim_id = cc.claim_id
)

, join_every_row_to_later_closes as (
  select
      aa.patient_data_source_id
    , aa.claim_id
    , aa.row_num
    , bb.row_num as row_num_b
  from close_flags as aa
  inner join close_flags as bb
    on aa.patient_data_source_id = bb.patient_data_source_id
    and aa.row_num <= bb.row_num
  where bb.close_flag = 1
)

, find_min_closing_row_num_for_every_claim as (
  select
      patient_data_source_id
    , claim_id
    , min(row_num_b) as min_closing_row
  from join_every_row_to_later_closes
  group by
      patient_data_source_id
    , claim_id
)

, add_min_closing_row_to_every_claim as (
  select
      aa.patient_data_source_id
    , aa.claim_id
    , aa.start_date
    , aa.end_date
    , aa.discharge_disposition_code
    , aa.facility_id
    , aa.facility_id_imputed_flag
    , aa.row_num
    , aa.close_flag
    , bb.min_closing_row
  from close_flags as aa
  left join find_min_closing_row_num_for_every_claim as bb
    on aa.patient_data_source_id = bb.patient_data_source_id
    and aa.claim_id = bb.claim_id
)

, add_encounter_id as (
  select
      aa.patient_data_source_id
    , aa.claim_id
    , aa.start_date
    , aa.end_date
    , aa.discharge_disposition_code
    , aa.facility_id
    , aa.facility_id_imputed_flag
    , aa.row_num
    , aa.close_flag
    , aa.min_closing_row
    , bb.claim_id as encounter_id
  from add_min_closing_row_to_every_claim as aa
  left join add_min_closing_row_to_every_claim as bb
    on aa.patient_data_source_id = bb.patient_data_source_id
    and aa.min_closing_row = bb.row_num
)

select
    patient_data_source_id
  , claim_id
  , start_date
  , end_date
  , discharge_disposition_code
  , facility_id
  , facility_id_imputed_flag
  , row_number() over (partition by encounter_id order by start_date, end_date, claim_id) as encounter_claim_number
  , row_number() over (partition by encounter_id order by start_date desc, end_date desc, claim_id desc) as encounter_claim_number_desc
  , close_flag
  , min_closing_row
  , dense_rank() over (order by encounter_id) as encounter_id
from add_encounter_id
