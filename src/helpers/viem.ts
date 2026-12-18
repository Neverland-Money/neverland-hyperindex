/**
 * Viem utilities for contract reads via eth_call
 * Centralized RPC client configuration and common contract read operations
 */

import { createPublicClient, http, type Address, defineChain } from 'viem';

// Define Monad chain
export const monadChain = defineChain({
  id: 143,
  name: 'Monad',
  nativeCurrency: { name: 'Monad', symbol: 'MON', decimals: 18 },
  rpcUrls: {
    default: { http: ['https://rpc-mainnet.monadinfra.com'] },
  },
  blockExplorers: {
    default: { name: 'MonadVision', url: 'https://monadvision.com' },
  },
});

/**
 * Shared public client for contract reads
 *
 * IMPORTANT: Uses https://rpc-mainnet.monadinfra.com which provides:
 * - Historical state access for eth_call, eth_getBalance, eth_getCode, etc.
 * - Lookback depends on RPC provider's disk capacity (~40k blocks on 2TB SSD)
 * - Regular full nodes (rpc.monad.xyz) do NOT provide arbitrary historic state
 *
 * Due to Monad's high throughput (5000 tx/block @ 0.4s), historical state access
 * is limited. Use events/indexer for long-term historical data needs.
 */
export const publicClient = createPublicClient({
  chain: monadChain,
  transport: http(),
});

// Standard ERC20 ABI for common reads
export const ERC20_ABI = [
  {
    inputs: [{ name: 'account', type: 'address' }],
    name: 'balanceOf',
    outputs: [{ type: 'uint256' }],
    stateMutability: 'view',
    type: 'function',
  },
  {
    inputs: [],
    name: 'name',
    outputs: [{ type: 'string' }],
    stateMutability: 'view',
    type: 'function',
  },
  {
    inputs: [],
    name: 'decimals',
    outputs: [{ type: 'uint8' }],
    stateMutability: 'view',
    type: 'function',
  },
  {
    inputs: [],
    name: 'symbol',
    outputs: [{ type: 'string' }],
    stateMutability: 'view',
    type: 'function',
  },
] as const;

// Standard ERC721 ABI for NFT reads
export const ERC721_ABI = [
  {
    inputs: [{ name: 'owner', type: 'address' }],
    name: 'balanceOf',
    outputs: [{ type: 'uint256' }],
    stateMutability: 'view',
    type: 'function',
  },
  {
    inputs: [{ name: 'tokenId', type: 'uint256' }],
    name: 'ownerOf',
    outputs: [{ type: 'address' }],
    stateMutability: 'view',
    type: 'function',
  },
] as const;

export const NFT_PARTNERSHIP_REGISTRY_ABI = [
  {
    inputs: [],
    name: 'getActivePartnerships',
    outputs: [{ type: 'address[]' }],
    stateMutability: 'view',
    type: 'function',
  },
] as const;

/**
 * Read ERC721 NFT balance for an address at a specific block
 *
 * @param nftContract - NFT contract address
 * @param ownerAddress - Owner address to check
 * @param blockNumber - Block number to query at (optional, defaults to latest)
 * @returns Balance if successful, null if historical state unavailable
 *
 * Note: Monad's historical RPC only maintains ~40k blocks of state.
 * If querying older blocks, this will return null and caller should
 * fall back to event-driven tracking.
 */
export async function readNFTBalance(
  nftContract: string,
  ownerAddress: string,
  blockNumber?: bigint
): Promise<bigint | null> {
  try {
    return (await publicClient.readContract({
      address: nftContract as Address,
      abi: ERC721_ABI,
      functionName: 'balanceOf',
      args: [ownerAddress as Address],
      blockNumber,
    })) as bigint;
  } catch {
    // Historical state not available - return null to signal fallback needed
    // console.warn(
    //   `Failed to read NFT balance for ${nftContract}:${ownerAddress} at block ${blockNumber}. ` +
    //     `Historical state may not be available. Error: ${error}`
    // );
    return null;
  }
}

export async function readActivePartnerships(
  registryAddress: string,
  blockNumber?: bigint
): Promise<string[] | null> {
  try {
    const params: { blockNumber?: bigint } = {};
    if (blockNumber !== undefined) {
      params.blockNumber = blockNumber;
    }

    return (await publicClient.readContract({
      address: registryAddress as Address,
      abi: NFT_PARTNERSHIP_REGISTRY_ABI,
      functionName: 'getActivePartnerships',
      ...params,
    })) as string[];
  } catch {
    // console.warn(
    //   `Failed to read active NFT partnerships at block ${blockNumber}. ` +
    //     `Historical state may not be available. Error: ${error}`
    // );
    return null;
  }
}

/**
 * Read ERC20 token balance for an address
 */
export async function readTokenBalance(
  tokenContract: string,
  ownerAddress: string
): Promise<bigint> {
  return (await publicClient.readContract({
    address: tokenContract as Address,
    abi: ERC20_ABI,
    functionName: 'balanceOf',
    args: [ownerAddress as Address],
  })) as bigint;
}

/**
 * Read ERC20 token decimals
 */
export async function readTokenDecimals(
  tokenContract: string,
  blockNumber?: bigint
): Promise<number> {
  const params: { blockNumber?: bigint } = {};
  if (blockNumber !== undefined) {
    params.blockNumber = blockNumber;
  }
  return (await publicClient.readContract({
    address: tokenContract as Address,
    abi: ERC20_ABI,
    functionName: 'decimals',
    ...params,
  })) as number;
}

/**
 * Read ERC20 token symbol
 */
export async function readTokenSymbol(
  tokenContract: string,
  blockNumber?: bigint
): Promise<string> {
  const params: { blockNumber?: bigint } = {};
  if (blockNumber !== undefined) {
    params.blockNumber = blockNumber;
  }
  return (await publicClient.readContract({
    address: tokenContract as Address,
    abi: ERC20_ABI,
    functionName: 'symbol',
    ...params,
  })) as string;
}

/**
 * Read ERC20 token name
 */
export async function readTokenName(tokenContract: string, blockNumber?: bigint): Promise<string> {
  const params: { blockNumber?: bigint } = {};
  if (blockNumber !== undefined) {
    params.blockNumber = blockNumber;
  }
  return (await publicClient.readContract({
    address: tokenContract as Address,
    abi: ERC20_ABI,
    functionName: 'name',
    ...params,
  })) as string;
}

export async function tryReadTokenMetadata(
  tokenContract: string,
  blockNumber?: bigint
): Promise<{ symbol?: string; name?: string; decimals?: number } | null> {
  const attempt = async (block?: bigint) => {
    let symbol: string | undefined;
    let name: string | undefined;
    let decimals: number | undefined;

    try {
      symbol = await readTokenSymbol(tokenContract, block);
    } catch {
      symbol = undefined;
    }

    try {
      name = await readTokenName(tokenContract, block);
    } catch {
      name = undefined;
    }

    try {
      decimals = await readTokenDecimals(tokenContract, block);
    } catch {
      decimals = undefined;
    }

    if (!symbol && !name && decimals === undefined) {
      return null;
    }

    return { symbol, name, decimals };
  };

  let metadata = await attempt(blockNumber);
  if (!metadata && blockNumber !== undefined) {
    metadata = await attempt(undefined);
  }

  return metadata;
}

/**
 * Generic contract read with custom ABI
 */
export async function readContract<T = unknown>(
  contractAddress: string,
  abi: unknown[],
  functionName: string,
  args: unknown[] = []
): Promise<T> {
  return (await publicClient.readContract({
    address: contractAddress as Address,
    abi,
    functionName,
    args,
    // biome-ignore lint/suspicious/noExplicitAny: The ABI and function name are selected at runtime.
  } as any)) as T;
}
