import { useEffect, useState, useCallback } from "react";
import { fetchTransactions, fetchStores, fetchStats } from "./api";

const STATUS_OPTIONS = ["", "PAID", "PENDING", "FAILED"];

export default function App() {
  const [items, setItems] = useState([]);
  const [cursor, setCursor] = useState(null);
  const [hasMore, setHasMore] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(null);

  const [stores, setStores] = useState([]);
  const [stats, setStats] = useState(null);

  const [filters, setFilters] = useState({
    store_id: "",
    status: "",
    search: "",
  });

  const loadPage = useCallback(async (resetCursor = false) => {
    setLoading(true);
    setError(null);
    try {
      const params = { ...filters, limit: 25 };
      if (!resetCursor && cursor) params.cursor = cursor;

      const data = await fetchTransactions(params);
      setItems((prev) => (resetCursor ? data.items : [...prev, ...data.items]));
      setCursor(data.next_cursor);
      setHasMore(data.has_more);
    } catch (e) {
      setError(e.message);
    } finally {
      setLoading(false);
    }
  }, [filters, cursor]);

  useEffect(() => {
    fetchStores().then(setStores).catch(() => {});
    fetchStats().then(setStats).catch(() => {});
  }, []);

  useEffect(() => {
    setItems([]);
    setCursor(null);
    loadPage(true);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [filters]);

  return (
    <div className="min-h-screen bg-gray-50 p-6">
      <h1 className="text-2xl font-semibold mb-4">Transaction Viewer</h1>

      {stats && (
        <div className="mb-4 flex gap-4 text-sm text-gray-600">
          <span>Total: <strong>{stats.total_transactions}</strong></span>
          {stats.by_status.map((s) => (
            <span key={s.status}>{s.status}: <strong>{s.count}</strong></span>
          ))}
        </div>
      )}

      <div className="flex gap-3 mb-4">
        <input
          type="text"
          placeholder="Search transaction ID..."
          className="border rounded px-3 py-2 text-sm"
          value={filters.search}
          onChange={(e) => setFilters({ ...filters, search: e.target.value })}
        />
        <select
          className="border rounded px-3 py-2 text-sm"
          value={filters.store_id}
          onChange={(e) => setFilters({ ...filters, store_id: e.target.value })}
        >
          <option value="">All stores</option>
          {stores.map((s) => <option key={s} value={s}>{s}</option>)}
        </select>
        <select
          className="border rounded px-3 py-2 text-sm"
          value={filters.status}
          onChange={(e) => setFilters({ ...filters, status: e.target.value })}
        >
          {STATUS_OPTIONS.map((s) => (
            <option key={s} value={s}>{s || "All statuses"}</option>
          ))}
        </select>
      </div>

      {error && <p className="text-red-600 mb-3">Error: {error}</p>}

      <div className="bg-white rounded shadow overflow-hidden">
        <table className="w-full text-sm">
          <thead className="bg-gray-100 text-left">
            <tr>
              <th className="p-3">Transaction ID</th>
              <th className="p-3">Store</th>
              <th className="p-3">Amount</th>
              <th className="p-3">Status</th>
              <th className="p-3">Date</th>
            </tr>
          </thead>
          <tbody>
            {items.map((t) => (
              <tr key={t.id} className="border-t">
                <td className="p-3">{t.transaction_id}</td>
                <td className="p-3">{t.store_id}</td>
                <td className="p-3">₹{t.amount.toFixed(2)}</td>
                <td className="p-3">
                  <span className={`px-2 py-1 rounded text-xs ${
                    t.status === "PAID" ? "bg-green-100 text-green-700" :
                    t.status === "FAILED" ? "bg-red-100 text-red-700" :
                    "bg-yellow-100 text-yellow-700"
                  }`}>
                    {t.status}
                  </span>
                </td>
                <td className="p-3">{new Date(t.transaction_date).toLocaleString()}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div className="mt-4">
        {hasMore && (
          <button
            onClick={() => loadPage(false)}
            disabled={loading}
            className="bg-blue-600 text-white px-4 py-2 rounded text-sm disabled:opacity-50"
          >
            {loading ? "Loading..." : "Load more"}
          </button>
        )}
        {!hasMore && items.length > 0 && (
          <p className="text-gray-400 text-sm">No more results.</p>
        )}
      </div>
    </div>
  );
}