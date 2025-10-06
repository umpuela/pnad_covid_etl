WITH base_flags AS (
    SELECT
        year,
        month,
        month_name,
        region,
        state,
        household_location_type,
        gender,
        race,
        income_bracket,
        education_level,
        age_group,
        contact_restriction_level,
        has_covid,
        has_health_insurance,
        reason_for_work_absence,
        employment_type,
        
        CASE
            WHEN has_any_symptom = TRUE
            THEN 1
            ELSE 0
        END AS has_symptom_flag,
        CASE
            WHEN is_risk_group = TRUE
            THEN 1
            ELSE 0
        END AS is_risk_group_flag,
        CASE
            WHEN has_any_symptom = TRUE AND sought_healthcare = 'Sim'
            THEN 1
            ELSE 0
        END AS sought_healthcare_flag,
        CASE
            WHEN was_tested_for_covid = 'Sim'
            THEN 1
            ELSE 0
        END AS was_tested_for_covid_flag,
        CASE
            WHEN has_covid = TRUE
            THEN 1
            ELSE 0
        END AS has_covid_flag,
        CASE
            WHEN received_emergency_aid = 'Sim'
            THEN 1
            ELSE 0
        END AS received_emergency_aid_flag,
        CASE
            WHEN worked_last_week = 'Sim'
            THEN 1
            ELSE 0
        END AS worked_last_week_flag,
        CASE
            WHEN is_remote_work = 'Sim'
            THEN 1
            ELSE 0
        END AS is_remote_work_flag,
        CASE
            WHEN has_health_insurance = 'Sim'
            THEN 1
            ELSE 0
        END AS has_health_insurance_flag,
        CASE
            WHEN was_away_from_work = 'Sim'
            THEN 1
            ELSE 0
        END AS was_away_from_work_flag,
        symptom_count
    FROM
        pnad_silver_view
)

SELECT
    year,
    month,
    month_name,
    region,
    state,
    household_location_type,
    gender,
    race,
    income_bracket,
    education_level,
    age_group,
    contact_restriction_level,
    has_covid,
    has_health_insurance,
    reason_for_work_absence,
    employment_type,

    COUNT(*) AS total_interviewed,
    SUM(has_symptom_flag) AS symptomatic_count,
    SUM(is_risk_group_flag) AS is_risk_group_count,
    SUM(sought_healthcare_flag) AS sought_healthcare_count,
    SUM(has_health_insurance_flag) AS has_health_insurance_count,
    SUM(symptom_count) AS total_symptoms_in_group,
    SUM(was_tested_for_covid_flag) AS was_tested_for_covid_count,
    SUM(has_covid_flag) AS has_covid_count,
    SUM(received_emergency_aid_flag) AS received_emergency_aid_count,
    SUM(worked_last_week_flag) AS worked_last_week_count,
    SUM(is_remote_work_flag) AS is_remote_work_count,
    SUM(was_away_from_work_flag) AS was_away_from_work_count
FROM
    base_flags
GROUP BY
    year,
    month,
    month_name,
    region,
    state,
    household_location_type,
    gender,
    race,
    income_bracket,
    education_level,
    age_group,
    contact_restriction_level,
    has_covid,
    has_health_insurance,
    reason_for_work_absence,
    employment_type;