import { useQuery } from "@tanstack/react-query";
import { useSearch } from "@tanstack/react-router";
import { readGraphRequest } from "../../table/api/graphQueries";
import { useTableGraphData } from "../../table/tableGraphData";
import { assistantStatusQueryOptions } from "../api/assistantApi";
import { createGraphContextSource } from "../assistantContext";
import { getConversationKey } from "../assistantConversation";
import AssistantChat from "./AssistantChat";

const Assistant = () => {
  const search = useSearch({ strict: false });
  const graphData = useTableGraphData();
  const statusQuery = useQuery(assistantStatusQueryOptions());

  if (statusQuery.data?.enabled !== true) return null;

  const parameters = readGraphRequest(search);
  const conversationKey = getConversationKey(parameters);

  return (
    <AssistantChat
      key={conversationKey}
      conversationKey={conversationKey}
      contextSource={createGraphContextSource(graphData)}
      maxContextCharacters={statusQuery.data.max_context_characters}
      parameters={parameters}
    />
  );
};

export default Assistant;
