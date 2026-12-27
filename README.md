# Batch 16 - Python Task 9: Social Comments Ingestion

**Author:** Darshana.K  
**Mentor:** MadhanPrasad Mathivanan  
**Track:** A (YouTube Data API v3)

## What it does
Fetches 50-100 YouTube comments, cleans the text, quarantines empty or
short comments, loads the rest into `stg_social_comments` and writes a
reconciliation audit log.

## Setup
```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item config\settings.example.ini config\settings.ini
```
Then add your database password, video ID and API key to `config\settings.ini`.

## Run
```powershell
python src\ingest_social_comments.py
```

## Outputs
- `output/raw_comments.json` - unprocessed API data
- `output/quarantined_comments.csv` - rejected rows with reasons
- `logs/social_ingestion.log` - run log and audit
- `stg_social_comments` - cleaned data