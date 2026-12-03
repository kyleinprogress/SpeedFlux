import sys

from influxdb_client import InfluxDBClient
from influxdb_client.client.write_api import SYNCHRONOUS
from influxdb_client.rest import ApiException
import speedflux


class Influx:
    def __init__(self, config):
        self.config = config
        self._client = None
        self._write_api = None
        self.retries = 0
        if not self.config.INFLUX_DB_TOKEN or not self.config.INFLUX_DB_ORG:
            raise ValueError(
                "INFLUX_DB_TOKEN and INFLUX_DB_ORG must both be set")
        self.init_db()

    @property
    def url(self):
        address = self.config.INFLUX_DB_ADDRESS
        if '://' in address:  # Full URL given, e.g. https://influx.lan:8086
            return address
        return f"http://{address}:{self.config.INFLUX_DB_PORT}"

    @property
    def client(self):
        if not self._client:
            self._client = InfluxDBClient(
                url=self.url,
                token=self.config.INFLUX_DB_TOKEN,
                org=self.config.INFLUX_DB_ORG)
            self._write_api = self._client.write_api(
                write_options=SYNCHRONOUS)
            speedflux.LOG.debug("Client extablished")
        return self._client

    def init_db(self):
        # The bucket is not created here: a bucket-scoped token can't create
        # buckets, so this only checks that the server is reachable.
        speedflux.LOG.debug("Checking connection to InfluxDB")
        while not self.client.ping():
            if self.retries == 3:
                speedflux.LOG.error(
                    "Database Init failed for 3rd time. Exiting")
                sys.exit()
            self.retries += 1
            speedflux.LOG.error(
                "Could not reach InfluxDB. This likely means that the DB "
                "is down or INFLUX_DB_ADDRESS is incorrect. It's currently "
                f"'{self.url}'")
            speedflux.LOG.error(f"Retry {self.retries}: Initiliazing DB.")
        self.initilized = True

    def format_data(self, data):
        influx_data = [
            {
                'measurement': 'ping',
                'time': data['timestamp'],
                'fields': {
                    'jitter': data['ping'].get('jitter', 0),
                    'latency': data['ping'].get('latency', 0)
                }
            },
            {
                'measurement': 'download',
                'time': data['timestamp'],
                'fields': {
                    # Byte to Megabit
                    'bandwidth': data['download'].get('bandwidth', 0) / 125000,
                    'bytes': data['download'].get('bytes', 0),
                    'elapsed': data['download']['elapsed']
                }
            },
            {
                'measurement': 'upload',
                'time': data['timestamp'],
                'fields': {
                    # Byte to Megabit
                    'bandwidth': data['upload'].get('bandwidth', 0) / 125000,
                    'bytes': data['upload']['bytes'],
                    'elapsed': data['upload']['elapsed']
                }
            },
            {
                'measurement': 'packetLoss',
                'time': data['timestamp'],
                'fields': {
                    'packetLoss': int(data.get('packetLoss', 0))
                }
            },
            {
                'measurement': 'speeds',
                'time': data['timestamp'],
                'fields': {
                    'jitter': data['ping'].get('jitter', 0),
                    'latency': data['ping'].get('latency', 0),
                    'packetLoss': int(data.get('packetLoss', 0)),
                    # Byte to Megabit
                    'bandwidth_down': data['download'].get(
                        'bandwidth', 0) / 125000,
                    'bytes_down': data['download'].get(
                        'bytes', 0),
                    'elapsed_down': data['download'].get(
                        'elapsed'),
                    # Byte to Megabit
                    'bandwidth_up': data['upload'].get(
                        'bandwidth', 0) / 125000,
                    'bytes_up': data['upload'].get(
                        'bytes', 0),
                    'elapsed_up': data['upload'].get(
                        'elapsed')
                }
            }
        ]
        tags = self.tag_selection(data)
        if tags is not None:
            for measurement in influx_data:
                measurement['tags'] = tags

        return influx_data

    def write(self, data, data_type='Speedtest'):
        try:
            self.client  # Make sure the write API exists
            self._write_api.write(
                bucket=self.config.INFLUX_DB_BUCKET, record=data)
            speedflux.LOG.info(F"{data_type} data written successfully")
            speedflux.LOG.debug(F"Wrote `{data}` to Influx")
            self.retries = 0
        except ApiException as rejected:
            # The server answered and refused the write. Retrying won't help.
            speedflux.LOG.error(
                f"InfluxDB rejected the {data_type} write "
                f"(HTTP {rejected.status}). Check INFLUX_DB_TOKEN, "
                "INFLUX_DB_ORG and INFLUX_DB_BUCKET "
                f"('{self.config.INFLUX_DB_BUCKET}').")
            speedflux.LOG.error(rejected)
        except Exception as bad_connection:
            if self.retries == 3:
                speedflux.LOG.error(
                    'Max retries exceeded for write. Check that database'
                    ' is on and can receive data')
                speedflux.LOG.error('Exiting')
                sys.exit()

            speedflux.LOG.error("Connection error occurred during write")
            speedflux.LOG.error(bad_connection)
            self.retries += 1
            speedflux.LOG.error("Reinitiating database and retrying.")
            self.init_db()
            self.write(data, data_type)

    def tag_selection(self, data):
        tags = self.config.INFLUX_DB_TAGS
        options = {}

        # tag_switch takes in _data and attaches CLIoutput to more readable ids
        tag_switch = {
            'namespace': self.config.NAMESPACE,
            'isp': data['isp'],
            'interface': data['interface']['name'],
            'internal_ip': data['interface']['internalIp'],
            'interface_mac': data['interface']['macAddr'],
            'vpn_enabled': (
                False if data['interface']['isVpn'] == 'false' else True),
            'external_ip': data['interface']['externalIp'],
            'server_id': data['server']['id'],
            'server_name': data['server']['name'],
            'server_location': data['server']['location'],
            'server_country': data['server']['country'],
            'server_host': data['server']['host'],
            'server_port': data['server']['port'],
            'server_ip': data['server']['ip'],
            'speedtest_id': data['result']['id'],
            'speedtest_url': data['result']['url']
        }

        if tags is None:
            tags = 'namespace'
        elif '*' in tags:
            return tag_switch
        else:
            tags = 'namespace, ' + tags

        tags = tags.split(',')
        for tag in tags:
            # split the tag string, strip and add selected tags to {options}
            # with corresponding tag_switch data
            tag = tag.strip()
            options[tag] = tag_switch[tag]
        return options

    def process_data(self, data):
        data = self.format_data(data)
        self.write(data)
