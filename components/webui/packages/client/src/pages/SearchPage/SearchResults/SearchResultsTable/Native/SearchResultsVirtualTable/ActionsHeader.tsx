import {DownloadOutlined} from "@ant-design/icons";
import {
    Button,
    Tooltip,
} from "antd";

import useSearchStore from "../../../../SearchState/index";


/**
 * Column header component with an export-all button.
 *
 * @return
 */
const ActionsHeader = () => {
    const handleSearchResultsExport = useSearchStore((state) => state.handleSearchResultsExport);
    const numResults = useSearchStore((state) => state.numSearchResultsTable);
    const hitsComplete = useSearchStore((state) => state.hitsComplete);

    return (
        <Tooltip title={"Export all results as JSONL"}>
            <Button
                disabled={false === hitsComplete || 0 === numResults}
                icon={<DownloadOutlined/>}
                size={"small"}
                type={"text"}
                onClick={handleSearchResultsExport}/>
        </Tooltip>
    );
};

export default ActionsHeader;
