/** The note to show for a kill's answer, or null when there is nothing to say. */
export function killNotice(status: string): string | null {
  switch (status) {
    case 'committing':
      return 'The statement is committing and can no longer be stopped. Its rows are kept if the commit succeeds.';
    case 'already-completed':
      return 'Statement had already completed before the kill reached it.';
    default:
      return null;
  }
}
