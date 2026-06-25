import dotenv from 'dotenv';
import path from 'path';

dotenv.config({ path: path.resolve(process.cwd(), '.env') });

function required(key: string): string {
  const val = process.env[key];
  if (!val) throw new Error(`Missing required environment variable: ${key}`);
  return val;
}

function optional(key: string, fallback: string): string {
  return process.env[key] || fallback;
}

export const config = {
  // Network
  network: optional('NETWORK', 'devnet') as 'mainnet' | 'devnet',

  // RPC
  rpcUrl: optional('RPC_URL', 'https://api.devnet.solana.com'),
  rpcWsUrl: optional('RPC_WS_URL', 'wss://api.devnet.solana.com'),

  // Wallet – required at runtime, but allow empty for type-checking during build
  privateKey: process.env.PRIVATE_KEY || '',

  // Geyser
  geyserEndpoint: optional('GEYSER_ENDPOINT', ''),
  geyserToken: optional('GEYSER_TOKEN', ''),

  // Jito
  jitoBlockEngineUrl: optional(
    'JITO_BLOCK_ENGINE_URL',
    'https://mainnet.block-engine.jito.wtf'
  ),
  jitoTipStreamUrl: optional(
    'JITO_TIP_STREAM_URL',
    'wss://bundles-api-rest.jito.wtf/api/v1/bundles/tip_stream'
  ),

  // AI Agent
  anthropicApiKey: optional('ANTHROPIC_API_KEY', ''),
  aiModel: optional('AI_MODEL', 'claude-3-5-sonnet-20241022'),

  // Demo
  bundleCount: parseInt(optional('BUNDLE_COUNT', '12'), 10),
  faultInjection: optional('FAULT_INJECTION', 'false') === 'true',
  faultInjectionIndex: parseInt(optional('FAULT_INJECTION_INDEX', '4'), 10),
  simulationMode: optional('SIMULATION_MODE', 'true') === 'true',

  // Logging
  logLevel: optional('LOG_LEVEL', 'info'),
};

// ── Jito tip accounts (mainnet) ──────────────────────────────────────────────
// These are the 8 official Jito tip accounts. A SOL transfer to any one of
// them is treated as a bundle tip by the Jito block engine.
export const JITO_TIP_ACCOUNTS: string[] = [
  '96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5',
  'HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe',
  'Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY',
  'ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zcaozgViWG',
  'DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh',
  'ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt',
  'DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL',
  '3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT',
];

// Memo program ID (same on all clusters)
export const MEMO_PROGRAM_ID = 'MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr';
