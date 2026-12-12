FROM python:3.12-slim
WORKDIR /app

# install dependencies first so Docker can cache this layer
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# then copy the code
COPY pipeline/ pipeline/
COPY config/ config/
COPY cli.py .

CMD ["python", "cli.py", "--all"]