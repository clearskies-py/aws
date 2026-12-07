"""Tests for SqsRetry helper class."""

from __future__ import annotations

import unittest

from clearskies.di import Di

from clearskies_aws.exceptions import MaxRetriesExceeded, SqsRetryException
from clearskies_aws.helpers.sqs_retry import SqsRetry


class SqsRetryTest(unittest.TestCase):
    """Test SqsRetry helper functionality."""

    def setUp(self):
        """Set up test dependencies."""
        self.di = Di()
        self.di.inject_properties(SqsRetry)

    def test_exponential_backoff_calculation(self):
        """Test exponential backoff calculation."""
        helper = SqsRetry(
            receive_count=1,
            strategy="exponential",
            base_delay=10,
            max_delay=900,
            max_retries=5,
        )

        # receive_count=1: 10 * 2^0 = 10
        self.assertEqual(helper._calculate_backoff(), 10)

        # receive_count=2: 10 * 2^1 = 20
        helper.receive_count = 2
        self.assertEqual(helper._calculate_backoff(), 20)

        # receive_count=3: 10 * 2^2 = 40
        helper.receive_count = 3
        self.assertEqual(helper._calculate_backoff(), 40)

        # receive_count=10: should hit max_delay
        helper.receive_count = 10
        self.assertEqual(helper._calculate_backoff(), 900)

    def test_linear_backoff_calculation(self):
        """Test linear backoff calculation."""
        helper = SqsRetry(
            receive_count=1,
            strategy="linear",
            base_delay=10,
            max_delay=900,
            max_retries=5,
        )
        # receive_count=1: 10 * 1 = 10
        self.assertEqual(helper._calculate_backoff(), 10)

        # receive_count=2: 10 * 2 = 20
        helper.receive_count = 2
        self.assertEqual(helper._calculate_backoff(), 20)

        # receive_count=5: 10 * 5 = 50
        helper.receive_count = 5
        self.assertEqual(helper._calculate_backoff(), 50)

        # receive_count=100: should hit max_delay
        helper.receive_count = 100
        self.assertEqual(helper._calculate_backoff(), 900)

    def test_fibonacci_backoff_calculation(self):
        """Test fibonacci backoff calculation."""
        helper = SqsRetry(
            receive_count=1,
            strategy="fibonacci",
            base_delay=10,
            max_delay=900,
            max_retries=5,
        )
        # Fibonacci sequence: 1, 1, 2, 3, 5, 8, 13, 21...
        # receive_count=1: 10 * 1 = 10
        self.assertEqual(helper._calculate_backoff(), 10)

        # receive_count=2: 10 * 1 = 10
        helper.receive_count = 2
        self.assertEqual(helper._calculate_backoff(), 10)

        # receive_count=3: 10 * 2 = 20
        helper.receive_count = 3
        self.assertEqual(helper._calculate_backoff(), 20)

        # receive_count=4: 10 * 3 = 30
        helper.receive_count = 4
        self.assertEqual(helper._calculate_backoff(), 30)

        # receive_count=5: 10 * 5 = 50
        helper.receive_count = 5
        self.assertEqual(helper._calculate_backoff(), 50)

    def test_custom_backoff_callable(self):
        """Test custom backoff callable."""

        def custom_backoff(receive_count, base_delay, max_delay):
            # Custom: multiply receive count by 30 seconds
            return min(receive_count * 30, max_delay)

        helper = SqsRetry(
            receive_count=2,
            strategy="custom",
            base_delay=10,
            max_delay=900,
            max_retries=5,
            backoff_callable=custom_backoff,
        )
        # receive_count=2: 2 * 30 = 60
        self.assertEqual(helper._calculate_backoff(), 60)

    def test_should_retry_true(self):
        """Test should_retry returns True when under max_retries."""
        helper = SqsRetry(
            receive_count=3,
            max_retries=5,
        )
        self.assertTrue(helper.should_retry())

    def test_should_retry_false(self):
        """Test should_retry returns False when at max_retries."""
        helper = SqsRetry(
            receive_count=5,
            max_retries=5,
        )
        self.assertFalse(helper.should_retry())

    def test_should_retry_false_exceeded(self):
        """Test should_retry returns False when exceeded max_retries."""
        helper = SqsRetry(
            receive_count=6,
            max_retries=5,
        )
        self.assertFalse(helper.should_retry())

    def test_retry_later_raises_retry_exception_with_backoff(self):
        """Test retry_later hands the calculated delay to the context."""
        helper = SqsRetry(receive_count=2, strategy="exponential", base_delay=10, max_retries=5)

        with self.assertRaises(SqsRetryException) as context:
            helper.retry_later("Resource not ready")

        self.assertEqual(20, context.exception.delay)
        self.assertEqual("Resource not ready", str(context.exception))

    def test_retry_later_with_custom_delay(self):
        """Test retry_later with custom delay override."""
        helper = SqsRetry(receive_count=2, max_retries=5)

        with self.assertRaises(SqsRetryException) as context:
            helper.retry_later("Resource not ready", delay=300)

        self.assertEqual(300, context.exception.delay)

    def test_retry_later_raises_max_retries_exceeded(self):
        """Test retry_later raises MaxRetriesExceeded when at limit."""
        helper = SqsRetry(
            receive_count=5,
            max_retries=5,
        )

        with self.assertRaises(MaxRetriesExceeded) as context:
            helper.retry_later("Resource not ready")

        self.assertIn("Max retries (5) exceeded", str(context.exception))

    def test_fibonacci_sequence_correctness(self):
        """Test fibonacci sequence generation is correct."""
        helper = SqsRetry()

        # Test known fibonacci numbers
        self.assertEqual(helper._fibonacci(0), 1)  # Edge case: at least 1
        self.assertEqual(helper._fibonacci(1), 1)
        self.assertEqual(helper._fibonacci(2), 1)
        self.assertEqual(helper._fibonacci(3), 2)
        self.assertEqual(helper._fibonacci(4), 3)
        self.assertEqual(helper._fibonacci(5), 5)
        self.assertEqual(helper._fibonacci(6), 8)
        self.assertEqual(helper._fibonacci(7), 13)
        self.assertEqual(helper._fibonacci(8), 21)

    def test_fibonacci_backoff(self):
        """Test backoff calculation with different base delays."""
        helper = SqsRetry(
            receive_count=3,
            strategy="exponential",
            base_delay=30,
            max_delay=900,
            max_retries=5,
        )

        # Test known fibonacci numbers
        self.assertEqual(helper._fibonacci(0), 1)  # Edge case: at least 1
        self.assertEqual(helper._fibonacci(1), 1)
        self.assertEqual(helper._fibonacci(2), 1)
        self.assertEqual(helper._fibonacci(3), 2)
        self.assertEqual(helper._fibonacci(4), 3)
        self.assertEqual(helper._fibonacci(5), 5)
        self.assertEqual(helper._fibonacci(6), 8)
        self.assertEqual(helper._fibonacci(7), 13)
        self.assertEqual(helper._fibonacci(8), 21)

    def test_different_base_delays(self):
        """Test backoff calculation with different base delays."""
        helper = SqsRetry(
            receive_count=3,
            strategy="exponential",
            base_delay=30,
            max_delay=900,
            max_retries=5,
        )
        # receive_count=3: 30 * 2^2 = 120
        self.assertEqual(helper._calculate_backoff(), 120)
