import unittest
import apache_beam as beam

from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from task2 import TransactionPipeline


class TestTransactionPipeline(unittest.TestCase):

    def test_transaction_pipeline(self):

        input_data = [
            "2009-12-31 23:59:59 UTC,walletA,walletB,500.00",
            "2010-01-01 10:00:00 UTC,walletC,walletD,25.50",
            "2010-01-01 12:30:00 UTC,walletE,walletF,74.50",
            "2011-05-15 09:15:10 UTC,walletG,walletH,100.00",
            "2011-05-15 11:45:55 UTC,walletI,walletJ,200.00",
            "2012-07-20 14:22:01 UTC,walletK,walletL,19.99",
            "2012-07-20 16:10:45 UTC,walletM,walletN,5000.75",
            "2015-03-18 08:00:00 UTC,walletO,walletP,300.25",
            "2015-03-18 18:45:30 UTC,walletQ,walletR,699.75",
            "2017-08-31 17:00:09 UTC,walletS,walletT,13700000023.08",
            "2018-11-11 21:11:11 UTC,walletU,walletV,20.00",
            "2019-04-01 07:30:00 UTC,walletW,walletX,150.10"
            
        ]
        
        expected_output = [
            '{"date": "2010-01-01", "total_amount": 100.0}',
            '{"date": "2011-05-15", "total_amount": 300.0}',
            '{"date": "2012-07-20", "total_amount": 5000.75}',
            '{"date": "2015-03-18", "total_amount": 1000.0}',
            '{"date": "2017-08-31", "total_amount": 13700000023.08}',
            '{"date": "2019-04-01", "total_amount": 150.1}'
        ]

        with TestPipeline() as p:
            
            result = (
                p
                | "Create Test Data" >> beam.Create(input_data)
                | "Run Transaction Pipeline" >> TransactionPipeline()
                
            )

            assert_that(
                result,
                equal_to(expected_output, equals_fn=lambda a, b: sorted(a) == sorted(b))
            )
    

if __name__ == "__main__":
    unittest.main()