window.NORTHWIND_CONFIG = {
  // Copy this file to config.js (gitignored) and paste in the deployed
  // ApiEndpoint CloudFormation stack output. Example:
  // https://abc123.execute-api.eu-west-2.amazonaws.com/events
  API_URL: "REPLACE_ME_AFTER_DEPLOY",     // To avoid committing your API, you should use a local env variable for testing and for the cloud use secret manager
};
