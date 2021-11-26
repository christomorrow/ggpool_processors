import os

import setuptools
from setuptools import setup

# Utility function to read the README file.
# Used for the long_description.  It's nice, because now 1) we have a top level
# README file and 2) it's easier to type in the README file than to put a raw
# string in below ...
def read(fname):
    return open(os.path.join(os.path.dirname(__file__), fname)).read()


setup(
    name="ggpool_processors",
    version="0",
    author="Chris Phan",
    author_email="cphan408@gmail.com",
    description=("Chia Pool based on Chia Pool Reference"),
    license="Apache",
    packages=setuptools.find_packages("pool", "pool.*"),
    install_requires=["wheel", "chia-blockchain"],
    long_description=read("README.md"),
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Topic :: Utilities",
    ],
    python_requires='>=3.8'
)
