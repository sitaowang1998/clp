import {
    beforeEach,
    describe,
    expect,
    it,
    vi,
} from "vitest";

import useSearchStore, {SEARCH_STATE_DEFAULT} from "./index";
import {SEARCH_UI_STATE} from "./typings";


vi.mock("../SearchResults/SearchResultsTable/Native/SearchResultsVirtualTable/typings", () => ({
    formatResultAsJsonl: () => "",
}));
vi.mock("../SearchResults/SearchResultsTable/Native/utils", () => ({
    formatExportFilenameTimestamp: () => "",
}));

describe("native search output completion", () => {
    beforeEach(() => {
        useSearchStore.setState({
            ...SEARCH_STATE_DEFAULT,
            searchJobId: "1",
            searchUiState: SEARCH_UI_STATE.QUERYING,
        });
    });

    it.each(["hits",
        "timeline"] as const)("can receive %s first", (first) => {
        const {completeNativeOutput} = useSearchStore.getState();
        completeNativeOutput("1", first);
        expect(useSearchStore.getState().searchUiState).toBe(SEARCH_UI_STATE.QUERYING);
        completeNativeOutput("1", "hits" === first ?
            "timeline" :
            "hits");
        expect(useSearchStore.getState().searchUiState).toBe(SEARCH_UI_STATE.DONE);
    });

    it("ignores completion from an older query", () => {
        useSearchStore.getState().completeNativeOutput("2", "hits");
        expect(useSearchStore.getState().hitsComplete).toBe(false);
    });

    it.each([SEARCH_UI_STATE.FAILED,
        SEARCH_UI_STATE.CANCELLED])(
        "preserves a terminal outcome while published hits arrive",
        (outcome) => {
            const {completeNativeOutput} = useSearchStore.getState();
            useSearchStore.setState({searchUiState: outcome});
            completeNativeOutput("1", "hits");
            expect(useSearchStore.getState().hitsComplete).toBe(true);
            expect(useSearchStore.getState().searchUiState).toBe(outcome);
        }
    );
});
