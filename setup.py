from setuptools import setup, find_packages

setup(
    name="real-time-analytics-platform",
    version="1.0.0",
    description="ClickHouse + Kafka real-time analytics platform with sub-second latency",
    author="Tesla Shan",
    packages=find_packages(),
    install_requires=[
        "kafka-python>=2.0.2",
        "clickhouse-connect>=0.6.0",
        "flask>=2.3.0",
        "flask-cors>=4.0.0",
        "numpy>=1.24.0",
        "pandas>=2.0.0",
        "python-dateutil>=2.8.0",
    ],
    python_requires=">=3.8",
    entry_points={
        'console_scripts': [
            'analytics-dashboard=examples.run_dashboard:main',
        ],
    },
)