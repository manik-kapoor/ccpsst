from setuptools import setup, find_packages

setup(
    name='ccpsst',
    version='0.0.1',
    packages=find_packages(include=['app', 'app.*', 'hive.*']),
    url='https://@almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/_git/CCP-StressTesting',
    license='bank',
    author='bank',
    author_email='CCPSSTDevTeam@bankofengland.co.uk',
    description='Package for the CCP-Stress Testing project',
    long_description="Package for the CCP-Stress Testing project. It includes the code from each of the staging zones"
                     "(Raw, Structured, Refined and Consume) and the pre-ingestion extraction and validation process",
    install_requires=['boe-datahub-etl-framework==0.1.0', 'boe-datahub-xml-utilities==0.1.0'],
    include_package_data=True
)
