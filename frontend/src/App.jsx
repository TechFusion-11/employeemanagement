import React, { useEffect, useState } from 'react';
import CreateEmployeeForm from './components/CreateEmployeeForm';
import { PRODUCER_API, READ_SERVICE } from './api';

export default function App() {
  const [employees, setEmployees] = useState([]);
  const [error, setError] = useState(null);
  const [loading, setLoading] = useState(false);

  // fetch employees from read-service
  async function fetchEmployees() {
    setLoading(true);
    try {
      const res = await fetch(`${READ_SERVICE}/employees`);
      if (!res.ok) throw new Error(`Failed to fetch: ${res.status}`);
      const data = await res.json();
      setEmployees(data);
      setError(null);
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    fetchEmployees();
    const timer = setInterval(fetchEmployees, 2000); // polling for demo
    return () => clearInterval(timer);
  }, []);

  // called by CreateEmployeeForm
  async function createEmployee(payload) {
    const res = await fetch(`${PRODUCER_API}/employees`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload)
    });
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new Error(text || `Create failed (${res.status})`);
    }
    // optional immediate refresh; consumer will update eventually
    await fetchEmployees();
  }

  async function deleteEmployee(id) {
    if (!confirm('Delete employee?')) return;
    try {
      const res = await fetch(`${PRODUCER_API}/employees/${id}`, { method: 'DELETE' });
      if (!res.ok) throw new Error('Delete failed');
      await fetchEmployees();
    } catch (err) {
      setError(err.message);
    }
  }

  return (
    <div className="container">
      <div className="card">
        <h1>Employee Manager (Kafka)</h1>
        <p className="small">Writes → Producer API (4000). Reads → Read-service (5000). Polls every 2s (demo).</p>

        <h3>Create Employee</h3>
        <CreateEmployeeForm onCreate={createEmployee} />

        <hr />

        <h3>Employees ({employees.length})</h3>
        {error && <div style={{ color: 'red' }}>{error}</div>}
        {loading ? <div>Loading...</div> : (
          <div>
            {employees.length === 0 && <div className="small">No employees yet.</div>}
            {employees.map(emp => (
              <div key={emp.id} className="list-item">
                <div>
                  <div style={{ fontWeight: 600 }}>{emp.name} <span className="small">({emp.title})</span></div>
                  <div className="small">{emp.department} • {emp.email}</div>
                </div>
                <div style={{ display: 'flex', gap: 8 }}>
                  <button className="ghost" onClick={() => navigator.clipboard?.writeText(emp.id).catch(()=>{})}>Copy ID</button>
                  <button className="ghost" onClick={() => deleteEmployee(emp.id)}>Delete</button>
                </div>
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
