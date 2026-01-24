from setuptools import setup, find_packages

setup(
    name="yetanotherkafka",
    version="2.0.0",
    description="A distributed message streaming platform inspired by Apache Kafka",
    author="Your Name",
    author_email="your.email@example.com",
    packages=find_packages(),
    install_requires=[
        "aiofiles>=23.2.1",
        "pyyaml>=6.0.1",
        "fastapi>=0.104.1",
        "uvicorn[standard]>=0.24.0",
        "websockets>=12.0",
        "jinja2>=3.1.2",
        "python-multipart>=0.0.6",
        "docker>=7.0.0",
        "click>=8.1.7",
        "rich>=13.7.0",
        "pydantic>=2.5.0",
        "httpx>=0.25.2",
    ],
    extras_require={
        "dev": [
            "pytest>=7.4.3",
            "pytest-asyncio>=0.21.1",
            "black>=23.11.0",
        ]
    },
    entry_points={
        "console_scripts": [
            "yak=src.orchestrator.cli:yak",
            "yak-broker=src.broker.broker_server:main",
            "yak-zookeeper=src.zookeeper.zookeeper_server:main",
            "yak-producer=src.producer.producer_client:main",
            "yak-consumer=src.consumer.consumer_client:main",
        ]
    },
    python_requires=">=3.11",
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Topic :: Software Development :: Libraries",
        "Programming Language :: Python :: 3.11",
    ],
)
