from setuptools import setup

setup(
    name='ccpsst',
    version='0.0.1',
    packages=["ccpsst"],
    url='https://@almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/_git/CCP-StressTesting',
    license='bank',
    author='bank',
    author_email='',
    description='Data quality framework validation application for CCPSST.',
    long_description='This package contains a python application that utilises the data quality framework in order to '
                     'validate submission data from central counterparties to instill confidence in the submission '
                     'data prior to stress testing.',
    install_requires=[],
    include_package_data=True
)
