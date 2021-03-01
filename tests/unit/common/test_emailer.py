from etl_framework.common.utils.emailer import create_email_connection
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase


class TestAppLogger(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(cls):
        pass

    @classmethod
    def tearDownClass(cls):
        pass

    def test_create_email_connection_when_invalid_inputs_of_none(self):
        self.assertRaises(Exception, create_email_connection, address=None, port=None)
        self.assertRaises(Exception, create_email_connection, address=None, port="443")
        self.assertRaises(Exception, create_email_connection, address="127.0.0.1", port=None)
        self.assertRaises(Exception, create_email_connection, address="127.0.0.1", port=" ")