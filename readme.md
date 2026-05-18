Data Engineer Tech Test — Apache Beam Pipeline

This project implements a batch data processing pipeline using Apache Beam .
It processes transaction data, applies filtering rules, aggregates results by date, and outputs the final results in compressed JSON format.

Steps:
1. Reads transaction data from Google Cloud Storage
2. Parses each transaction record
  Filters records where:
  transaction_amount > 20
  transaction_year >= 2010
3. Extracts the transaction date (`YYYY-MM-DD`)
4. Groups transactions by date
5. Sums total transaction amounts per date
6. Outputs results as JSON Lines (`.jsonl.gz`)

Done in two different ways:
1- Task 1
2- Task 2

Project structure:
de_tech_test/
├── task2.py              # Main Apache Beam pipeline (Composite Transform)
├── task1.py              # Applied all transforms seperately
├── unitest.py            # Unit test
├── requirements.txt      # Dependencies
├── output/               # Output directory (git ignored)
└── README.md             # Project documentation

#  Setup Instructions for Mac (for windows instead of python3 use python)
## 1. Create virtual environment
python3 -m venv venv
source venv/bin/activate

## 2. Install dependencies
pip3 install -r requirements.txt

## 3. How to run
for task1 run python3 task1.py
for task2 run python3 task2.py
for unittest run  python3 -m unittest unitest.py

Git Ignore (following files aren't there on the repo)
output/
*.gz
venv/



