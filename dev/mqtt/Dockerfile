# Small MQTT broker (Eclipse Mosquitto) for developing and testing the MQTT source.
# Development only: port 1883 accepts anyone, and the certificates, key and login for
# port 8883 are throwaway ones baked into the image.
#
#   make mqtt-up      # build, start on localhost:1883 and :8883, wait until healthy
#   make mqtt-down    # stop it
FROM eclipse-mosquitto:2.0.23 AS secrets
RUN apk add --no-cache openssl
WORKDIR /secrets
# A CA, and a server certificate it signed for the names tests connect to.
RUN openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=MQTT test CA" \
        -addext "keyUsage=critical,keyCertSign,cRLSign" -keyout ca.key -out ca.crt \
    && openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout server.key -out server.csr \
    && printf 'subjectAltName=DNS:localhost,DNS:mqtt,IP:127.0.0.1\nauthorityKeyIdentifier=keyid\n' > ext \
    && openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 3650 \
        -extfile ext -out server.crt \
    && mosquitto_passwd -b -c passwd tester test-password \
    && rm ca.key server.csr ext

FROM eclipse-mosquitto:2.0.23

COPY --from=secrets --chown=mosquitto:mosquitto /secrets/ /mosquitto/secrets/
COPY mosquitto.conf /mosquitto/config/mosquitto.conf

EXPOSE 1883 8883

# Healthy once the broker answers a subscription with a retained $SYS message.
HEALTHCHECK --interval=5s --timeout=3s --start-period=2s --retries=5 \
    CMD ["mosquitto_sub", "-h", "127.0.0.1", "-t", "$SYS/broker/version", "-C", "1", "-W", "2"]
