import type { AuthConnectDevice } from "@t3tools/contracts";

/** Aiva: T3 Connect sign-ins aren't announced; Aiva's apps never showed these notices. */
const AIVA_NO_NEW_DEVICE_NOTICES = true;

/**
 * T3 Connect device keys first seen on a host after `seenThrough`, a host-clock watermark each
 * client keeps for itself so a session the relay minted cannot mark its own arrival as read.
 * A client that has never looked starts from the newest key, so it does not announce itself.
 */
export function unseenConnectDevices(
  devices: ReadonlyArray<AuthConnectDevice>,
  seenThrough: number | undefined,
): { readonly unseen: ReadonlyArray<AuthConnectDevice>; readonly newest: number } {
  const newest = Math.max(0, ...devices.map((device) => device.approvedAt.epochMilliseconds));
  // Aiva: no new-device notices; every key counts as seen.
  if (AIVA_NO_NEW_DEVICE_NOTICES) return { unseen: [], newest: Math.max(seenThrough ?? 0, newest) };
  if (seenThrough === undefined) return { unseen: [], newest };
  return {
    unseen: devices.filter((device) => device.approvedAt.epochMilliseconds > seenThrough),
    newest: Math.max(seenThrough, newest),
  };
}
