# Image du service d'auto-réparation
FROM python:3.12-slim

# Client Docker (uniquement le binaire) : le service lance `docker start / restart`
# via le socket Docker de l'hôte, monté dans le conteneur
COPY --from=docker:27-cli /usr/local/bin/docker /usr/local/bin/docker

WORKDIR /app
COPY autoreparation/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY autoreparation/ ./autoreparation/
ENV PYTHONUNBUFFERED=1

CMD ["python", "-m", "autoreparation.main"]
