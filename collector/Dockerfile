# Image du collecteur de métriques
FROM python:3.12-slim

# Client Docker (uniquement le binaire) : le collecteur lance `docker stats`
# via le socket Docker de l'hôte, monté dans le conteneur
COPY --from=docker:27-cli /usr/local/bin/docker /usr/local/bin/docker

WORKDIR /app
COPY collector/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY collector/ ./collector/
ENV PYTHONUNBUFFERED=1

CMD ["python", "-m", "collector.main"]
