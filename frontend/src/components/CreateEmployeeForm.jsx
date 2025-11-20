import React, { useState } from 'react';

/**
 * CreateEmployeeForm
 * - onCreate(payload) is called when the form is submitted
 * - minimal validation (name + email required)
 */
export default function CreateEmployeeForm({ onCreate }) {
  const [form, setForm] = useState({ name: '', title: '', department: '', email: '' });
  const [submitting, setSubmitting] = useState(false);
  const [err, setErr] = useState(null);

  function update(field, value) {
    setForm(prev => ({ ...prev, [field]: value }));
  }

  async function submit(e) {
    e.preventDefault();
    setErr(null);
    if (!form.name.trim() || !form.email.trim()) {
      setErr('Name and email are required');
      return;
    }
    setSubmitting(true);
    try {
      await onCreate({ ...form, name: form.name.trim(), email: form.email.trim() });
      setForm({ name: '', title: '', department: '', email: '' });
    } catch (error) {
      setErr(error?.message || 'Failed to create');
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <form onSubmit={submit} style={{ display: 'grid', gap: 8 }}>
      <div className="row">
        <input placeholder="Name" value={form.name} onChange={e => update('name', e.target.value)} style={{ flex: 2 }} required />
        <input placeholder="Title" value={form.title} onChange={e => update('title', e.target.value)} style={{ flex: 1 }} />
        <input placeholder="Department" value={form.department} onChange={e => update('department', e.target.value)} style={{ flex: 1 }} />
      </div>

      <div className="row">
        <input placeholder="Email" value={form.email} onChange={e => update('email', e.target.value)} style={{ flex: 1 }} type="email" required />
        <button type="submit" disabled={submitting}>{submitting ? 'Creating…' : 'Create'}</button>
      </div>

      {err && <div style={{ color: 'red' }}>{err}</div>}
    </form>
  );
}
