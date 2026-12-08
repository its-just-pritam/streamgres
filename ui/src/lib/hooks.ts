import { useQuery } from '@tanstack/react-query'
import { api } from './api'
import { useApp } from './app'

export function useOverview() {
  const { user, refreshMs } = useApp()
  return useQuery({ queryKey: ['overview', user], queryFn: () => api.overview(user), refetchInterval: refreshMs })
}

export function useTopicNames(): string[] {
  const overview = useOverview()
  return (overview.data?.topicSummaries ?? []).map((t) => t.name)
}
