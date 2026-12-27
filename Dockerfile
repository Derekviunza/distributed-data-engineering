FROM python:3.11-slim

WORKDIR /workspace
COPY pyproject.toml README.md ./
COPY src ./src
COPY pyspark_jobs ./pyspark_jobs
COPY tests ./tests

RUN pip install --no-cache-dir pyarrow
ENV PYTHONPATH=/workspace/src
RUN python -m unittest discover -s tests -v

ENTRYPOINT ["python", "-m", "distributed_de"]
CMD ["benchmark"]
