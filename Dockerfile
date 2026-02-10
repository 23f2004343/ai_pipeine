FROM python:3.10-slim

WORKDIR /app

COPY requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

# Expose the port
EXPOSE 8000

# Command to run the application
# Using shell form to allow variable expansion if needed, but simple form is safer
# We will use port 8000 by default. Render can configure this.
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
