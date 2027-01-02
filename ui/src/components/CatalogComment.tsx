/** The `COMMENT ON` text of a table or a column, with an ellipsis when the server cut it. */
export default function CatalogComment({
  of: { comment, commentTruncated },
}: {
  of: { comment?: string | null; commentTruncated?: boolean };
}) {
  if (!comment) return null;
  return (
    <span
      className="catalog-comment"
      title={commentTruncated ? 'Only the start of a long comment is shown' : undefined}
    >
      {comment}{commentTruncated && '…'}
    </span>
  );
}
