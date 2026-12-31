/**
 * The environment variables this module uses, shown on the `/environment` page.
 * Set `secret: true` for a value that must never be shown.
 */
const env = [
  {
    key: 'TEMPORAL_ADDRESS',
    description: 'Address of the Temporal server. A named connection can use TEMPORAL_<CONNECTION>_ADDRESS instead.',
    defaultValue: 'localhost:7233',
  },
  {
    key: 'TEMPORAL_NAMESPACE',
    description: 'Temporal namespace. A named connection can use TEMPORAL_<CONNECTION>_NAMESPACE instead.',
    defaultValue: 'default',
  },
  {
    key: 'TEMPORAL_API_KEY',
    description: 'Temporal API key. A named connection can use TEMPORAL_<CONNECTION>_API_KEY instead.',
    secret: true,
  },
  {
    key: 'TEMPORAL_CLIENT_CONNECTIONS',
    description: 'Temporal connection of each client, as clientKey=CONNECTION pairs separated by commas. A client with one acts, and starts its workflows\' runs, only through TEMPORAL_<CONNECTION>_ADDRESS, _NAMESPACE, _API_KEY and _TLS_* (address and namespace required, nothing filled in from the server-wide variables). A client without one cannot use the Temporal operations; its workflows use the server-wide connection. Give each client its own connection, or at least its own namespace.',
    secret: true,
  },
  {
    key: 'TEMPORAL_TASK_QUEUE',
    description: 'Temporal task queue used when a workflow step does not name one.',
  },
  {
    key: 'TEMPORAL_TLS_CERT_PATH',
    description: 'Path of the client certificate for the Temporal server.',
  },
  {
    key: 'TEMPORAL_TLS_KEY_PATH',
    description: 'Path of the client certificate\'s private key.',
  },
  {
    key: 'TEMPORAL_TLS_CA_PATH',
    description: 'Path of the certificate authority file used to verify the Temporal server.',
  },
  {
    key: 'TEMPORAL_TLS_SERVER_NAME',
    description: 'Server name to expect in the Temporal server\'s certificate.',
  },
  {
    key: 'TEMPORAL_BRIDGE_SWEEP_INTERVAL_MS',
    description: 'Time in milliseconds between checks for finished Temporal workflows.',
    defaultValue: '30000',
  },
  {
    key: 'REACTORY_API_URL',
    description: 'URL of this API, used by Temporal workers to report events.',
  },
  {
    key: 'REACTORY_CLIENT_KEY',
    description: 'Client key Temporal workers use to call this API.',
    secret: false,
  },
  {
    key: 'REACTORY_CLIENT_PWD',
    description: 'Client password Temporal workers use to call this API.',
    secret: true,
  },
  {
    key: 'REACTORY_DATA',
    description: 'Root folder for data that is not part of the application itself, such as the workflow catalogue, plugins and profiles. Falls back to APP_DATA_ROOT.',
  },
  {
    key: 'REACTORY_POD_ID',
    description: 'Identifier of this server process, used as the owner of distributed locks. Built from the host name and process id when not set.',
  },
];

export default env;
