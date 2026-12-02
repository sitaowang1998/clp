import {useTimelineResults} from "@webui/api-client/useTimelineResults";

import {apiClient} from "../../../../../api/search";
import useSearchStore from "../../../SearchState/index";
import {SEARCH_UI_STATE} from "../../../SearchState/typings";


/**
 * Custom hook to stream aggregation results for the current aggregationJobId from the API
 * server's SSE endpoint.
 *
 * @return
 */
const useAggregationResults = () => {
    const aggregationJobId = useSearchStore((state) => state.aggregationJobId);

    return useTimelineResults(apiClient, aggregationJobId, {
        onDone: () => {
            useSearchStore.getState().completeNativeOutput(aggregationJobId, "timeline");
        },
        onError: (err) => {
            console.error("Failed to stream aggregation results:", err);
            const {searchUiState, updateSearchUiState} = useSearchStore.getState();
            if (SEARCH_UI_STATE.QUERYING === searchUiState) {
                updateSearchUiState(SEARCH_UI_STATE.FAILED);
            }
        },
    });
};

export {useAggregationResults};
