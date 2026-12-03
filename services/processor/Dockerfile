FROM python:3.12-slim-bookworm
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY windows.py processor.py ./
CMD ["python", "-u", "processor.py"]
