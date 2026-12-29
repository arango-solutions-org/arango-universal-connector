"""MQTT source (push, broker subscription).

Only ``client.py`` may import ``paho.mqtt``; everything else talks to the ``MqttClient``
protocol. Design: docs/design/mqtt.md.
"""
