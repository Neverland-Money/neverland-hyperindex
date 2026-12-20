import type { EvmOnEventContext as HandlerContext } from 'envio';

// A position stays open down to its last scaled unit, regardless of rounding.
const OPEN_DEBT = { scaledDebt: { _gt: 0n } } as const;

function isOpenDebt(scaledDebt: bigint): boolean {
  return scaledDebt > OPEN_DEBT.scaledDebt._gt;
}

export async function updateOpenDebtCount(
  context: HandlerContext,
  userId: string,
  previous: bigint,
  current: bigint
): Promise<void> {
  const change = Number(isOpenDebt(current)) - Number(isOpenDebt(previous));
  if (change === 0) return;
  const user = await context.User.get(userId);
  if (!user) return;
  context.User.set({
    ...user,
    borrowedReservesCount: Math.max(0, user.borrowedReservesCount + change),
  });
}

// Read the replayed positions once at prefill, before restoring the User rows.
export async function countOpenDebts(context: HandlerContext): Promise<Map<string, number>> {
  const counts = new Map<string, number>();
  for (const { user_id } of await context.UserReserve.getWhere(OPEN_DEBT)) {
    counts.set(user_id, (counts.get(user_id) ?? 0) + 1);
  }
  return counts;
}
