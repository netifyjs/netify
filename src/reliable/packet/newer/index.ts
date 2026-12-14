/**
 * Whether sequence a comes after b, allowing for the 16 bit wrap
 * @param a the sequence to test
 * @param b the one to compare against
 */
export const isNewer = (a: number, b: number): boolean => {
  const distance = (a - b) & 0xffff

  return distance !== 0 && distance < 0x8000
}
