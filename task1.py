import apache_beam as beam
from datetime import datetime
import json

INPUT_FILE="gs://cloud-samples-data/bigquery/sample-transactions/transactions.csv"

def parse_transaction(row):
    fields=row.split(',')
    return {
        "transaction_datetm": fields[0],
        "transaction_origin": fields[1],
        "transaction_destination": fields[2],
        "transaction_amount": float(fields[3])

    }

def filter_transactions(record):

    amount_valid = record["transaction_amount"] > 20
    try:
        year_valid = (
            datetime.strptime(
                record["transaction_datetm"],
                "%Y-%m-%d %H:%M:%S UTC"
            ).year >= 2010
        )
        return amount_valid and year_valid
    except:
        return False



with beam.Pipeline() as p:
    (
        p
        |"Read CSV" >> beam.io.ReadFromText(INPUT_FILE,skip_header_lines=1)
        |"Parse Transactions" >> beam.Map(parse_transaction)
        |"Filter Transactions" >> beam.Filter(filter_transactions)
        |"Create Date Amount Pairs" >> beam.Map(
            lambda x: (
                x['transaction_datetm'][:10],
                x['transaction_amount']
            )
        )
        |"Sum By Date" >> beam.CombinePerKey(sum)
        |"Format Output" >> beam.Map(lambda x:{
            "date": x[0],
            "total_amount": round(x[1],2)
        }
        )
        |"Convert to json" >> beam.Map(json.dumps)

        
        |"Write Results" >> beam.io.WriteToText(file_path_prefix='output2/results',
                                                file_name_suffix='.jsonl.gz')
        
        

    )


