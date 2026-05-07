### Testing

We divide the tests into three distinct classes:

- Unit
- Functional
- Integration

#### Unit Tests

Tests individual functions at the most granular level. Completely coupled with the details of the implementation.
Any change of the implementation should result in changes to unit tests.

#### Functional Tests

Test more higher level function, e.g. public methods of some modules.
These have a lower coupling with the implementation details. Their aim is to test a functionality
that typically is by itself composed of small tasks.

Unit tests tell a developer that the code is doing things right;
functional tests tell a developer that the code is doing the right things.

#### Integration Tests

An integration test checks the integration between 2 or more systems/subsystems in your code.
Asserts that the integration is performing as expected.

Run unit tests with below, this breaks down tests into manageable chunks:

```
pytest -v tests/common
pytest -v tests/unit/raw_zone
pytest -v tests/unit/refined_zone
pytest -v tests/unit/structured_zone
pytest -v tests/integration
pytest -v tests/functional
```

When using PyCharm may wish to install the "nose" package for a better user experience when running tests.

General guidelines about how to write unit tests:

- A testing unit should focus on one tiny bit of functionality and prove it correct.

- Each test unit must be fully independent. Each test must be able to run alone, and also within the test suite, regardless of the order that they are called.

- Try hard to make tests that run fast. If one single test needs more than a few milliseconds to run, development will be slowed down or the tests will not be run as often as is desirable.

- Explore the tools and learn how to run a single test or a test case. Then, when developing a function inside a module, run this functional tests frequently, ideally automatically when you save the code.

- Always run the full test suite before a coding session, and run it again after.

- If you are in the middle of a development session and have to interrupt your work, it is a good idea to write a broken unit test about what you want to develop next. When coming back to work, you will have a pointer to where you were and get back on track faster.

- Use long and descriptive names for testing functions.

### How to run Spark 3

To run tests in Spark 3, use the Python script located at:
/tests/run_all_test_spark3.py
Currently, the setup requires pass the required test scenario parameters to the run configuration

1. To Run all test together (run multiple tests in a folder)
2. To Run a test file
3. Run specific test inside a test file
4. How to debug for spark 3

**1.To Run all test together:**
Edit the Run Configuration to add the parameter section
-f ../tests/unit/common

**2. To Run a test file:**
Edit the Run Configuration to add the parameter section
-t ../tests/unit/common/<test_file>.py

**3. Run specific test inside a test file:**

Edit the Run Configuration to add the parameter section
-t ../tests/unit/common/<test_file>.py::<Test Class>::<test name>

**4.How to debug for spark 3:**

To debug follow below steps :
add below code snippet to the test function you want to debug
import os
if os.environ.get('PYCHARM_DEBUG'):
     import pydevd_pycharm
     print("Waiting for debugger to attach...")
     pydevd_pycharm.settrace('localhost', port=5678, suspend=True)

In the run configuration on Environment Variables add
PYTHONUNBUFFERED=1;PYCHARM_DEBUG=1 apply and ok.