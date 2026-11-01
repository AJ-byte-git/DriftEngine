import { useQuery } from '@tanstack/react-query'
import { useState, useEffect } from 'react'
import { useSearchParams } from 'react-router-dom'
import { api } from '../api/client'
import DatabaseDropdown from '../components/DatabaseDropdown'
import MigrationTimeline from '../components/MigrationTimeline'
import SampleDataView from '../components/SampleDataView'
import SchemaView from '../components/SchemaView'
import { Skeleton, SkeletonTable, SkeletonTimeline } from '../components/Skeleton'
import TableSelector from '../components/TableSelector'

type Tab = 'schema' | 'history'

export default function ExplorerHistory() {
  const [searchParams] = useSearchParams()
  const [selectedDb, setSelectedDb] = useState(searchParams.get('db') ?? '')
  const [selectedTable, setSelectedTable] = useState('')
  const [activeTab, setActiveTab] = useState<Tab>('schema')

  // Sync db param from URL (e.g. navigated from Overview)
  useEffect(() => {
    const dbParam = searchParams.get('db')
    if (dbParam && dbParam !== selectedDb) setSelectedDb(dbParam)
  }, [searchParams]) // eslint-disable-line react-hooks/exhaustive-deps

  // Reset table when db changes
  useEffect(() => {
    setSelectedTable('')
  }, [selectedDb])

  const { data: dbList, isLoading: dbsLoading } = useQuery({
    queryKey: ['databases'],
    queryFn: api.databases,
    staleTime: Infinity,
  })

  const { data: tableList, isLoading: tablesLoading } = useQuery({
    queryKey: ['tables', selectedDb],
    queryFn: () => api.tables(selectedDb),
    enabled: !!selectedDb,
    staleTime: Infinity,
  })

  const { data: schemaData, isLoading: schemaLoading } = useQuery({
    queryKey: ['schema', selectedDb, selectedTable],
    queryFn: () => api.schema(selectedDb, selectedTable),
    enabled: !!selectedDb && !!selectedTable,
    staleTime: Infinity,
  })

  const { data: sampleData, isLoading: sampleLoading } = useQuery({
    queryKey: ['sample', selectedDb, selectedTable],
    queryFn: () => api.sample(selectedDb, selectedTable),
    enabled: !!selectedDb && !!selectedTable,
    staleTime: Infinity,
  })

  const { data: historyData, isLoading: historyLoading } = useQuery({
    queryKey: ['history', selectedDb, selectedTable],
    queryFn: () => api.history(selectedDb, selectedTable),
    enabled: !!selectedDb && !!selectedTable && activeTab === 'history',
    staleTime: Infinity,
  })

  return (
    <div className="flex h-full">
      {/* ── Left column — selectors ─────────────────────────────────────── */}
      <aside className="w-52 flex-shrink-0 border-r border-gray-800 px-4 py-6 space-y-6 overflow-y-auto">
        <DatabaseDropdown
          databases={dbList?.databases ?? []}
          selected={selectedDb}
          onChange={setSelectedDb}
          loading={dbsLoading}
        />

        {selectedDb && (
          <TableSelector
            tables={tableList?.tables ?? []}
            selected={selectedTable}
            onChange={setSelectedTable}
            loading={tablesLoading}
          />
        )}
      </aside>

      {/* ── Right column — content ──────────────────────────────────────── */}
      <div className="flex-1 overflow-y-auto px-8 py-6">
        {!selectedDb && (
          <div className="flex h-full items-center justify-center">
            <p className="text-gray-600">Select a database to begin.</p>
          </div>
        )}

        {selectedDb && !selectedTable && (
          <div className="flex h-full items-center justify-center">
            <p className="text-gray-600">Select a table from the left panel.</p>
          </div>
        )}

        {selectedDb && selectedTable && (
          <div className="space-y-6">
            {/* Tabs */}
            <div className="flex gap-1 border-b border-gray-800 pb-0">
              {(['schema', 'history'] as Tab[]).map((tab) => (
                <button
                  key={tab}
                  onClick={() => setActiveTab(tab)}
                  className={[
                    'px-4 py-2 text-sm font-medium capitalize border-b-2 -mb-px transition-colors',
                    activeTab === tab
                      ? 'border-indigo-500 text-indigo-400'
                      : 'border-transparent text-gray-500 hover:text-gray-300',
                  ].join(' ')}
                >
                  {tab === 'schema' ? 'Schema' : 'Migration History'}
                </button>
              ))}
            </div>

            {/* Schema tab */}
            {activeTab === 'schema' && (
              <div className="space-y-8">
                {schemaLoading ? (
                  <div className="space-y-3">
                    <Skeleton className="h-6 w-40" />
                    <SkeletonTable rows={5} cols={4} />
                  </div>
                ) : schemaData ? (
                  <SchemaView
                    table={schemaData.table}
                    columns={schemaData.columns}
                    rowCount={schemaData.row_count}
                  />
                ) : null}

                {/* Sample data */}
                <div>
                  <h3 className="mb-3 text-xs font-semibold uppercase tracking-widest text-gray-500">
                    Sample Data
                  </h3>
                  {sampleLoading ? (
                    <SkeletonTable rows={2} cols={4} />
                  ) : (
                    <SampleDataView rows={sampleData?.rows ?? []} />
                  )}
                </div>
              </div>
            )}

            {/* History tab */}
            {activeTab === 'history' && (
              <div>
                {historyLoading ? (
                  <SkeletonTimeline entries={3} />
                ) : (
                  <MigrationTimeline history={historyData?.history ?? []} />
                )}
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  )
}
