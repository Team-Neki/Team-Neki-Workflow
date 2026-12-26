"""검색 사전 발행. 서버 batch 의 dictionaryPublishJob 을 띄운다."""

from neki_workflow.flows.dictionary_publish.flow import dictionary_publish

__all__ = ["dictionary_publish"]
