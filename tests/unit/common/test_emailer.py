from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from etl_framework.common.utils.emailer import create_email_connection, send_email, close_email_server
import mock
from smtplib import SMTPException
from socket import error as SocketError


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

    def test_create_email_connection_when_address_unreachable(self):
        self.assertRaises(SocketError, create_email_connection, address="randomaddresswhichdoesntexist", port="25")

    @mock.patch('smtplib.SMTP')
    def test_create_email_connection_check_socket_exception_raised(self, mock_smtp):
        mock_smtp.side_effect = SocketError('404', 'Fake Exception')
        self.assertRaises(SocketError, create_email_connection, address="randomaddresswhichdoesntexist", port="25")

    @mock.patch('smtplib.SMTP')
    def test_create_email_connection_check_smtp_exception_raised(self, mock_smtp):
        mock_smtp.side_effect = SMTPException('404', 'Fake Exception')
        self.assertRaises(SMTPException, create_email_connection, address="10.66.15.25", port="25")

    def test_send_email_when_invalid_inputs_of_none(self):
        self.assertRaises(Exception, send_email, sender=None, recipients="reciever@test.com",
                          server='doesntexist', subject='test_email', message='test_message')
        self.assertRaises(Exception, send_email, sender="sender@test.com", recipients=None,
                          server='doesntexist', subject='test_email', message='test_message')
        self.assertRaises(Exception, send_email, sender="sender@test.com", recipients="reciever@test.com",
                          server=None, subject='test_email', message='test_message')
        self.assertRaises(Exception, send_email, sender="sender@test.com", recipients="reciever@test.com",
                          server='doesntexist', subject=None, message='test_message')
        self.assertRaises(Exception, send_email, sender="sender@test.com", recipients="reciever@test.com",
                          server='doesntexist', subject='test_email', message=None)

    @mock.patch('smtplib.SMTP')
    def test_send_email_check_smtp_simple_call_check(self, mock_smtp):
        test_sender = "sender@test.com"
        test_recipients = "reciever@test.com"
        test_subject = "test_email"
        test_message = "test_message"
        send_email(sender=test_sender, recipients=test_recipients,
                   server=mock_smtp, subject=test_subject, message=test_message)
        self.assertEqual(mock_smtp.sendmail.call_count, 1)
        self.assertTrue(mock_smtp.sendmail.called)

    @mock.patch('smtplib.SMTP')
    def test_send_email_check_smtp_simple_call_check_with_attachment(self, mock_smtp):
        my_text = "some text to return when read() is called on the file object"
        mocked_open_function = mock.mock_open(read_data=my_text)
        with mock.patch("__builtin__.open", mocked_open_function):
            test_sender = "sender@test.com"
            test_recipients = "reciever@test.com"
            test_subject = "test_email"
            test_message = "test_message"
            send_email(sender=test_sender, recipients=test_recipients,
                       server=mock_smtp, subject=test_subject, message=test_message, file_attachment="mocked")
        self.assertEqual(mock_smtp.sendmail.call_count, 1)
        self.assertTrue(mock_smtp.sendmail.called)

    @mock.patch('smtplib.SMTP')
    def test_send_email_check_smtp_exception_raised(self, mock_smtp):
        mock_smtp.sendmail.side_effect = SMTPException('404', 'Fake Exception')
        test_sender = "sender@test.com"
        test_recipients = "reciever@test.com"
        test_subject = "test_email"
        test_message = "test_message"
        self.assertRaises(SMTPException, send_email, sender=test_sender, recipients=test_recipients,
                          server=mock_smtp, subject=test_subject, message=test_message)

    @mock.patch('smtplib.SMTP')
    def test_close_email_server_check_exception_raised(self, mock_smtp):
        mock_smtp.quit.side_effect = Exception('404', 'Fake Exception')
        self.assertRaises(Exception, close_email_server, server=mock_smtp)

    @mock.patch('smtplib.SMTP')
    def test_close_email_server_simple_check(self, mock_smtp):
        mock_smtp.quit.return_value = 1
        actual = close_email_server(mock_smtp)
        expected = 1
        self.assertEquals(expected, actual)
        self.assertEqual(mock_smtp.quit.call_count, 1)
        self.assertTrue(mock_smtp.quit.called)
