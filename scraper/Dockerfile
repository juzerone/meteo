FROM registry.access.redhat.com/ubi9/python-312
COPY --chown=1001:0 requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --chown=1001:0 scraper.py .
CMD ["python", "-u", "scraper.py"]
