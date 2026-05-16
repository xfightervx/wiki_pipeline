## Overview
This project aims to extract the textual content of wikipedia data monthly in an efficent way and 
then embedding it into two types of embeddings to be queried later on

to run the project you should have installed [uv](https://docs.astral.sh/uv/getting-started/installation/) 

each folder should have it own envirement for dependency reasons.
you then have to install the dependancies 

The project consiste for now of 2 folders for now :

# wikipedia_experimnetation
this folder is the test and experemntation workspace with notebooks for benchmarking and developping function

# pipeline (empty for now)
is the actual pipeline with functions from the test workspace 
the inside folder will contain a readme file that explains the running process and how to modify it

start by downloading the files with running download_script.py (it download just 1% for the data )followed by 
extraction.py 
then reposition in the pipeline directory and run python -m processing_pipeline.text_processing

this is to make sure the packaging works


