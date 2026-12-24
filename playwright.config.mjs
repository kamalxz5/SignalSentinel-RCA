import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './tests/playwright',
  timeout: 30000,
  retries: 0,
  use: {
    baseURL: 'http://127.0.0.1:8797',
    headless: true
  },
  webServer: {
    command: 'powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Start-Server.ps1 -Port 8797',
    url: 'http://127.0.0.1:8797/api/health',
    reuseExistingServer: !process.env.CI,
    timeout: 30000
  }
});
