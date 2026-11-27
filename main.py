from gpiozero import MCP3008
import logging
import time

QUEUE = "moisture"

logging.basicConfig(
    filename="moisture_sensor.log",
    filemode="a",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)


moisture = MCP3008(0)


while True:
    time.sleep(10)

    logging.info(f"Moisture: {3300 * moisture.value:.3f} mV")
