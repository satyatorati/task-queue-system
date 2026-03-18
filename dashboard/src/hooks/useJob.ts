import { useQuery } from '@tanstack/react-query';
import { getJob } from '../api/jobsApi';

const ACTIVE_STATUSES = new Set(['QUEUED', 'IN_PROGRESS']);

export function useJob(id: string | null) {
  return useQuery({
    queryKey: ['job', id],
    queryFn: () => getJob(id!),
    enabled: !!id,
    refetchInterval: (query) => {
      const status = query.state.data?.status;
      return status && ACTIVE_STATUSES.has(status) ? 1_000 : false;
    },
  });
}
