import { defineConfig } from '@hey-api/openapi-ts';

export default defineConfig({
  input: '../../docs/contracts/openapi.json',
  output: 'src/generated',
  parser: {
    // watchTally reads this one. The generated code would stop when the server restarts.
    filters: {
      operations: { exclude: ['GET /api/v1/interactions/{interactionId}/tally/stream'] },
    },
  },
  plugins: [
    { name: '@hey-api/client-fetch', throwOnError: true },
    {
      name: '@hey-api/sdk',
      // It would send the token in every header the API takes one in, which Olly refuses.
      auth: false,
      operations: { strategy: 'single', containerName: 'OllyApi' },
    },
  ],
});
