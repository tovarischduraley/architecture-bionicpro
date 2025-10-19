import React, { useState } from 'react';
import { useKeycloak } from '@react-keycloak/web';

const ReportPage: React.FC = () => {
  const { keycloak, initialized } = useKeycloak();
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [reports, setReports] = useState<any[] | null>(null);

  const downloadReport = async () => {
    if (!keycloak?.token) {
      setError('Not authenticated');
      return;
    }

    try {
      setLoading(true);
      setError(null);

      await keycloak.updateToken(10)

      const apiUrl = process.env.REACT_APP_API_URL || 'http://localhost:8000'
      const response = await fetch(`${apiUrl}/reports`, {
        headers: {
          'Authorization': `Bearer ${keycloak.token}`
        }
      });

      console.log(await keycloak.loadUserInfo())

      if (!response.ok) {
        let message = `Error ${response.status}`;
        try {
          const data = await response.json();
          message += `: ${data.detail || JSON.stringify(data)}`;
        } catch {
          const text = await response.text();
          message += `: ${text}`;
        }
        throw new Error(message);
      }

      const data = await response.json();
      setReports(data.reports || []);

      
    } catch (err) {
      setError(err instanceof Error ? err.message : 'An error occurred');
    } finally {
      setLoading(false);
    }
  };

  if (!initialized) {
    return <div>Loading...</div>;
  }

  if (!keycloak.authenticated) {
    return (
      <div className="flex flex-col items-center justify-center min-h-screen bg-gray-100">
        <button
          onClick={() => keycloak.login()}
          className="px-4 py-2 bg-blue-500 text-white rounded hover:bg-blue-600"
        >
          Login
        </button>
      </div>
    );
  }

  return (
    <div className="flex flex-col min-h-screen bg-gray-100">
      <div className="p-8 bg-white rounded-lg shadow-md">
        <h1 className="text-2xl font-bold mb-6">Reports</h1>
        
        <div className="flex space-x-4 mt-6 mb-4">
          <button
            onClick={downloadReport}
            disabled={loading}
            className={`px-4 py-2 bg-green-600 text-white rounded-md shadow-sm hover:bg-green-700 focus:outline-none focus:ring-2 focus:ring-green-400 ${
              loading ? 'opacity-60 cursor-wait' : ''
            }`}
          >
            {loading ? 'Generating Report...' : 'Report'}
          </button>

            {error && (
              <div className="mt-4 p-4 bg-red-100 text-red-700 rounded">
                {error}
              </div>
            )}
        </div>

        {reports && (
          <table className="mt-9 table-auto border">
            <thead className="bg-gray-200">
              <tr>
                <th className="border px-4 py-2">user_name</th>
                <th className="border px-4 py-2">email</th>
                <th className="border px-4 py-2">created_at</th>
              </tr>
            </thead>
            <tbody>
              {reports.map((r, i) => (
                <tr key={i}>
                  <td className="border px-4 py-2">{r.user_name}</td>
                  <td className="border px-4 py-2">{r.email}</td>
                  <td className="border px-4 py-2">{r.created_at}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}  

        <div className="flex justify-between items-center mb-4 mt-4">
          <button
            onClick={() => keycloak.logout({ redirectUri: window.location.origin })}
            className="px-3 py-1 bg-gray-600 text-white rounded-md shadow-md hover:bg-gray-700 focus:outline-none focus:ring-2 focus:ring-gray-400"
          >
            Logout
          </button>
        </div>


      </div>
    </div>
  );
};

export default ReportPage;