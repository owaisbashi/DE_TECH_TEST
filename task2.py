import apache_beam as beam
from datetime import datetime
import json
INPUT_FILE="gs://cloud-samples-data/bigquery/sample-transactions/transactions.csv"

class TransactionPipeline(beam.PTransform):

    def expand(self, pcoll):

        return (
            pcoll
            | "Parse" >> beam.Map(self.parse)
            | "Filter" >> beam.Filter(self.filter)
            | "To dt" >> beam.Map(self.to_dt)
            | "Sum" >> beam.CombinePerKey(sum)
            | "Format" >> beam.Map(self.format)
            | "To JSON" >> beam.Map(json.dumps)
        )

    def parse(self, row):

        fields = row.split(",")

        return {
            "transaction_datetm": fields[0],
            "transaction_amount": float(fields[3])
        }

    def filter(self, record):

        try:
            return (
                record["transaction_amount"] > 20
                and int(record["transaction_datetm"][:4]) >= 2010
            )
        except:
            return False

    def to_dt(self, record):
        try:
            return (
                record["transaction_datetm"][:10],
                record["transaction_amount"]
            )
        except:
            return False

    def format(self, record):

        return {
            "date": record[0],
            "total_amount": round(record[1], 2)
        }
    

def run():

    with beam.Pipeline() as p:

        (
            p

            | "Read CSV" >> beam.io.ReadFromText(
                INPUT_FILE,
                skip_header_lines=1
            )

            | "Run Transaction Pipeline" >> TransactionPipeline()

            | "Write Results" >> beam.io.WriteToText(
                file_path_prefix="output/results",
                file_name_suffix=".jsonl.gz",
                
            )
        )

if __name__ == "__main__":
    run()