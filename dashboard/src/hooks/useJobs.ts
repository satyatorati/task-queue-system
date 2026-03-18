import { useQuery } from '@tanstack/react-query';
import { listJobs } from '../api/jobsApi';
import type { JobFilters } from '../api/types';

export function useJobs(filters: JobFilters = {}, page = 0) {
  return useQuery({
    queryKey: ['jobs', filters, page],
    queryFn: () => listJobs(filters, page),
    refetchInterval: 2_000,
    placeholderData: (prev) => prev,
  });
}
