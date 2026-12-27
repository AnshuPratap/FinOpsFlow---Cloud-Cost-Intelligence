# FinOpsFlow - Automated Data Profiling Report

- **Input**: `data_engineering\data\fixtures\focus_sample\processed\focus_raw_ingested.parquet`
- **Generated (UTC)**: `2026-12-26T05:32:34.777041+00:00`
- **Total rows**: 1,000
- **Total columns**: 47
- **Duplicate IDs (`Id`)**: 0 duplicate rows (1,000 distinct IDs)
- **Tags summary**: {'missing': 289, 'valid_object': 711}

## Generated Artifacts
- Missing value profile: `data_engineering\data\fixtures\focus_sample\reports\focus_missing_value_profile.csv`
- Numeric & timestamp profile: `data_engineering\data\fixtures\focus_sample\reports\focus_numeric_timestamp_profile.csv`
- Category profile: `data_engineering\data\fixtures\focus_sample\reports\focus_category_profile.csv`
- Tags profile & issues: `data_engineering\data\fixtures\focus_sample\reports\focus_tags_profile.csv`, `data_engineering\data\fixtures\focus_sample\reports\focus_tags_issues.csv`
- JSON profile summary: `data_engineering\data\fixtures\focus_sample\reports\focus_data_quality_profile.json`
