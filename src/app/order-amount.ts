const canonicalAmount = /^(?:0|[1-9][0-9]{0,7})\.[0-9]{2}$/;

export function isCanonicalOrderAmount(amount: unknown): amount is string {
  return typeof amount === "string" && canonicalAmount.test(amount) && amount !== "0.00";
}
