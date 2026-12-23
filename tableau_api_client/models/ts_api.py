"""Data classes generated from Tableau's REST API XML schema 3.30.

Do not edit: run ``python scripts/generate_models.py 3.30`` instead.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import IntEnum, StrEnum

from xsdata.models.datatype import XmlDateTime, XmlTime

__NAMESPACE__ = "http://tableau.com/api"

__all__ = [
    "AccelerationStatusType",
    "ApiTokenType",
    "AssociatedUserLuidListType",
    "AssociatedUserLuidMappingType",
    "AuthDetailsType",
    "AuthFederationConfigType",
    "AuthFederationConnectorListType",
    "AuthFederationConnectorType",
    "AuthFederationKeyType",
    "BackgroundJobListType",
    "BackgroundJobType",
    "BackgroundJobTypeStatus",
    "BridgeClientListType",
    "BridgeClientMoveRequestType",
    "BridgeClientType",
    "BridgeDomainRequestType",
    "BroadcastViewListType",
    "BroadcastViewSendType",
    "BroadcastViewType",
    "CapabilityType",
    "CapabilityTypeMode",
    "CapabilityTypeName",
    "CollectionType",
    "ColumnListType",
    "ColumnType",
    "ConnectedApplicationListType",
    "ConnectedApplicationProjectListType",
    "ConnectedApplicationSecretType",
    "ConnectedApplicationType",
    "ConnectionCredentialsType",
    "ConnectionListType",
    "ConnectionLuidListType",
    "ConnectionParamsForAnchorType",
    "ConnectionType",
    "ConnectorListType",
    "ConnectorType",
    "ContentActionType",
    "ContentActionTypeAction",
    "ContentItemListType",
    "ContentItemType",
    "ContentListType",
    "ContentLocationRequestType",
    "ContentTypeAndIdType",
    "ContentsCountsType",
    "CreateServerScimConfigRequestType",
    "CreateServerScimConfigRequestUpdateType",
    "CreateServerScimConfigResponseType",
    "CreateServerScimConfigResponseUpdateType",
    "CustomViewAsUserDefaultViewResultListType",
    "CustomViewAsUserDefaultViewResultType",
    "CustomViewListType",
    "CustomViewType",
    "DataAccelerationInfoType",
    "DataAlertCreateAlertType",
    "DataAlertCreateAlertTypeAlertCondition",
    "DataAlertCreateAlertTypeDevice",
    "DataAlertCreateAlertTypeFrequency",
    "DataAlertCreateAlertTypeVisibility",
    "DataAlertListType",
    "DataAlertType",
    "DataAlertTypeFrequency",
    "DataAlertUpdateStatusListType",
    "DataAlertUpdateStatusType",
    "DataAlertsRecipientListType",
    "DataAlertsRecipientType",
    "DataFreshnessPolicyType",
    "DataFreshnessPolicyTypeOption",
    "DataQualityIndicatorListType",
    "DataQualityIndicatorType",
    "DataQualityTriggerListType",
    "DataQualityTriggerType",
    "DataQualityWarningListType",
    "DataQualityWarningType",
    "DataSourceListType",
    "DataSourceType",
    "DataSourceTypeParentType",
    "DataUpdateActionType",
    "DataUpdateConditionType",
    "DataUpdateConstConditionType",
    "DataUpdateConstConditionTypeType",
    "DatabaseAnchorRequestType",
    "DatabaseAnchorResponseListType",
    "DatabaseAnchorResponseType",
    "DatabaseListType",
    "DatabaseType",
    "DatabaseTypeContentPermissions",
    "DatabaseTypeType",
    "DatasourceRevisionMetadataUpdateType",
    "DegradationListType",
    "DegradationType",
    "DomainDirectiveListType",
    "DomainDirectiveType",
    "EdgePoolDomainRequestType",
    "EdgePoolDomainType",
    "EdgePoolDomainTypeList",
    "EdgePoolRequestType",
    "EdgePoolResponseType",
    "EdgePoolResponseTypeList",
    "EdgePoolType",
    "EmbeddingSettingsType",
    "EncryptedKeychainListType",
    "ErrorType",
    "ExplanationType",
    "ExplanationTypeType",
    "ExtensionUrlStatusType",
    "ExtensionsSafeListEntry",
    "ExtensionsServerSettingsType",
    "ExtensionsSiteSettingsType",
    "ExternalAuthorizationServerListType",
    "ExternalAuthorizationServerType",
    "ExtractCreationJobType",
    "ExtractListType",
    "ExtractRefreshJobType",
    "ExtractType",
    "ExtractTypeType",
    "FavoriteListType",
    "FavoriteOrderingListType",
    "FavoriteOrderingType",
    "FavoriteType",
    "FavoriteTypeType",
    "FileUploadType",
    "FlowListType",
    "FlowOutputStepListType",
    "FlowOutputStepType",
    "FlowParameterAnyDomainType",
    "FlowParameterBinaryDomainType",
    "FlowParameterDomainType",
    "FlowParameterListDomainType",
    "FlowParameterListType",
    "FlowParameterListValueListType",
    "FlowParameterRangeDomainType",
    "FlowParameterRunListType",
    "FlowParameterRunType",
    "FlowParameterSpecType",
    "FlowParameterSystemDomainType",
    "FlowParameterType",
    "FlowRunFailureReasonType",
    "FlowRunListType",
    "FlowRunSpecType",
    "FlowRunSpecTypeRunMode",
    "FlowRunType",
    "FlowRunTypeStatus",
    "FlowType",
    "FlowWarningsListContainerType",
    "FlowWarningsListContainerTypeRunMode",
    "FrequencyDetailsType",
    "FreshAtScheduleType",
    "FreshAtScheduleTypeFrequency",
    "FreshEveryScheduleType",
    "FreshEveryScheduleTypeFrequency",
    "GenerativeAiRegistrationType",
    "GranteeCapabilitiesType",
    "GroupInfoListType",
    "GroupInfoType",
    "GroupListType",
    "GroupSetListType",
    "GroupSetType",
    "GroupType",
    "HelpEditionType",
    "ImportDirectiveType",
    "ImportDirectiveTypeGrantLicenseMode",
    "ImportSourceType",
    "IntervalType",
    "IntervalTypeHours",
    "IntervalTypeMinutes",
    "IntervalTypeValue",
    "IntervalTypeWeekDay",
    "JobType",
    "JobTypeMode",
    "JobTypeType",
    "LabelCategoryListType",
    "LabelCategoryType",
    "LabelListType",
    "LabelType",
    "LabelValueListType",
    "LabelValueType",
    "LensType",
    "LicensingRoleType",
    "LinkSiteMigrationType",
    "LinkUserExecutionContextType",
    "LinkUserIdptype",
    "LinkUserOperationResultType",
    "LinkUserOperationType",
    "LinkUserPayloadType",
    "LinkUserSiteRoleType",
    "LinkUserType",
    "LinkedTaskJobType",
    "LinkedTaskJobTypeStatus",
    "LinkedTaskListType",
    "LinkedTaskStepListType",
    "LinkedTaskStepType",
    "LinkedTaskType",
    "LocationType",
    "LocationTypeType",
    "McpSettingType",
    "McpSiteSettingsType",
    "MetricListType",
    "MetricType",
    "MobileSecuritySettingsListType",
    "MobileSecuritySettingsPolicyType",
    "MoveToNamedPoolType",
    "NotificationPreferenceUpdateStatusType",
    "NotificationPreferenceUpdateStatusTypeStatus",
    "NotificationsPreferenceUpdateStatusListType",
    "Onboarding",
    "OnboardingActionsType",
    "PaginationType",
    "ParentType",
    "ParentTypeType",
    "PermissionsType",
    "PersonalAccessTokenListType",
    "PersonalAccessTokenType",
    "PersonalAccessTokenValidationType",
    "PersonalAccessTokenWithSecretType",
    "PersonalSpaceType",
    "PolicyType",
    "ProductVersion",
    "ProjectListType",
    "ProjectRefInputType",
    "ProjectRefType",
    "ProjectType",
    "ProjectTypeContentPermissions",
    "PublishToSalesforceBatchType",
    "PublishToSalesforceInfoType",
    "PublishToSalesforceRequestType",
    "PublishingLimitsType",
    "RecentListType",
    "RecentType",
    "RecommendationDismissalType",
    "RecommendationListType",
    "RecommendationType",
    "RecommendedContentType",
    "ResourceList",
    "ResyncTcmuserPayloadType",
    "RevisionLimitTypeValue",
    "RevisionListType",
    "RevisionType",
    "RoutingRuleListType",
    "RoutingRuleProjectsRequestType",
    "RoutingRuleProjectsRequestTypeMode",
    "RoutingRuleRequestType",
    "RoutingRuleType",
    "RunFlowJobType",
    "SalesforceAppListType",
    "SalesforceAppType",
    "ScheduleListType",
    "ScheduleLuidListType",
    "ScheduleType",
    "ScheduleTypeExecutionOrder",
    "ScheduleTypeFrequency",
    "ScheduleTypeType",
    "ScimConfigurationListType",
    "ScimConfigurationType",
    "ServerApiTokenType",
    "ServerInfo",
    "ServerSettings",
    "ServiceTokenListType",
    "ServiceTokenType",
    "SessionType",
    "SessionsType",
    "SeverityLevelType",
    "SiteAuthConfigurationListType",
    "SiteAuthConfigurationType",
    "SiteEncryptionMetadata",
    "SiteListType",
    "SiteOidcconfigurationListType",
    "SiteOidcconfigurationType",
    "SiteRoleType",
    "SiteSettingType",
    "SiteType",
    "SiteTypeAdminMode",
    "SiteTypeAskDataMode",
    "SiteUserAuthSettingType",
    "StartingItemIdListType",
    "StatusNoteListType",
    "StatusNoteType",
    "StatusNoteTypeType",
    "StatusType",
    "SubscriptionContentType",
    "SubscriptionContentTypeType",
    "SubscriptionJobType",
    "SubscriptionListType",
    "SubscriptionType",
    "SuggestionFeedbackType",
    "SuggestionListType",
    "SuggestionType",
    "TableAnchorListType",
    "TableAnchorType",
    "TableListType",
    "TableType",
    "TableauCredentialsType",
    "TagBatchType",
    "TagListType",
    "TagType",
    "TasSiteOauthClientListType",
    "TasSiteOauthClientType",
    "TaskDataAccelerationType",
    "TaskExtractRefreshType",
    "TaskListType",
    "TaskRunFlowType",
    "TaskType",
    "ThumbnailsRefreshJobType",
    "TransactionLevelType",
    "TsRequest",
    "TsResponse",
    "UpdateUploadedFileJobType",
    "UserActionType",
    "UserListType",
    "UserNotificationsPreferenceListType",
    "UserNotificationsPreferenceType",
    "UserType",
    "ViewListType",
    "ViewType",
    "ViewerControlledThemeType",
    "ViewerControlledVizThemeType",
    "VirtualConnectionConnectionsType",
    "VirtualConnectionListType",
    "VirtualConnectionSourceConnectionType",
    "VirtualConnectionType",
    "WarningListType",
    "WarningType",
    "WebhookDestinationHttpType",
    "WebhookDestinationHttpTypeMethod",
    "WebhookDestinationType",
    "WebhookListType",
    "WebhookSourceEventDatasourceCreatedType",
    "WebhookSourceEventDatasourceDeletedType",
    "WebhookSourceEventDatasourceRefreshFailedType",
    "WebhookSourceEventDatasourceRefreshStartedType",
    "WebhookSourceEventDatasourceRefreshSucceededType",
    "WebhookSourceEventDatasourceUpdatedType",
    "WebhookSourceEventFlowCompletedType",
    "WebhookSourceEventLabelCreatedType",
    "WebhookSourceEventLabelDeletedType",
    "WebhookSourceEventLabelUpdatedType",
    "WebhookSourceEventViewDeletedType",
    "WebhookSourceEventWorkbookCreatedType",
    "WebhookSourceEventWorkbookDeletedType",
    "WebhookSourceEventWorkbookRefreshFailedType",
    "WebhookSourceEventWorkbookRefreshStartedType",
    "WebhookSourceEventWorkbookRefreshSucceededType",
    "WebhookSourceEventWorkbookUpdatedType",
    "WebhookSourceType",
    "WebhookTestResultType",
    "WebhookType",
    "WorkbookListType",
    "WorkbookRevisionMetadataUpdateType",
    "WorkbookType",
]


class AccelerationStatusType(StrEnum):
    ACCELERATED = "Accelerated"
    ADMIN_SUSPENDED = "AdminSuspended"
    AUTO_ACCELERATED = "AutoAccelerated"
    FAILED = "Failed"
    IN_PROGRESS = "InProgress"
    NOT_USEFUL = "NotUseful"
    OFF = "Off"
    ON = "On"
    PENDING = "Pending"
    SKIPPED_DUE_TO_RESOURCE_CONSTRAINT = "SkippedDueToResourceConstraint"
    SYSTEM_SUSPENDED = "SystemSuspended"
    UNKNOWN = "Unknown"
    WAITING = "Waiting"


@dataclass(kw_only=True)
class ApiTokenType:
    class Meta:
        name = "apiTokenType"

    client_name: None | str = field(
        default=None,
        metadata={
            "name": "clientName",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    scope: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    secret: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class AssociatedUserLuidListType:
    class Meta:
        name = "associatedUserLuidListType"

    associated_user_luid: list[str] = field(
        default_factory=list,
        metadata={
            "name": "associatedUserLuid",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class AssociatedUserLuidMappingType:
    class Meta:
        name = "associatedUserLuidMappingType"

    user_luid_pair: list[AssociatedUserLuidMappingType.UserLuidPair] = field(
        default_factory=list,
        metadata={
            "name": "userLuidPair",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )

    @dataclass(kw_only=True)
    class UserLuidPair:
        destination_site_user_luid: None | str = field(
            default=None,
            metadata={
                "name": "destinationSiteUserLuid",
                "type": "Attribute",
            },
        )
        source_site_user_luid: None | str = field(
            default=None,
            metadata={
                "name": "sourceSiteUserLuid",
                "type": "Attribute",
            },
        )


@dataclass(kw_only=True)
class AuthDetailsType:
    class Meta:
        name = "authDetailsType"

    auth_user_id: None | str = field(
        default=None,
        metadata={
            "name": "authUserId",
            "type": "Attribute",
        },
    )
    domain_name: None | object = field(
        default=None,
        metadata={
            "name": "domainName",
            "type": "Attribute",
        }
    )
    user_provision_luid: None | str = field(
        default=None,
        metadata={
            "name": "userProvisionLuid",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        }
    )


@dataclass(kw_only=True)
class AuthFederationConnectorType:
    class Meta:
        name = "authFederationConnectorType"

    audience: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    connector_class: None | str = field(
        default=None,
        metadata={
            "name": "connectorClass",
            "type": "Attribute",
        },
    )
    luid: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class AuthFederationKeyType:
    class Meta:
        name = "authFederationKeyType"

    alg: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    e: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    kid: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    kty: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    n: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    use: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


class BackgroundJobTypeStatus(StrEnum):
    CANCELLED = "Cancelled"
    FAILED = "Failed"
    IN_PROGRESS = "InProgress"
    PENDING = "Pending"
    SUCCESS = "Success"


@dataclass(kw_only=True)
class BridgeClientType:
    class Meta:
        name = "bridgeClientType"

    assigned_to_default_pool: None | bool = field(
        default=None,
        metadata={
            "name": "assignedToDefaultPool",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    last_status_connected_time: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "lastStatusConnectedTime",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    owner_email: None | str = field(
        default=None,
        metadata={
            "name": "ownerEmail",
            "type": "Attribute",
        },
    )
    owner_name: None | str = field(
        default=None,
        metadata={
            "name": "ownerName",
            "type": "Attribute",
        },
    )
    pool_id: None | str = field(
        default=None,
        metadata={
            "name": "poolId",
            "type": "Attribute",
        },
    )
    status: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    unassigned: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    version: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class BroadcastViewSendType:
    class Meta:
        name = "broadcastViewSendType"

    allow_downloads: None | bool = field(
        default=None,
        metadata={
            "name": "allowDownloads",
            "type": "Attribute",
        },
    )
    show_tabs: None | bool = field(
        default=None,
        metadata={
            "name": "showTabs",
            "type": "Attribute",
        },
    )
    show_watermark: None | bool = field(
        default=None,
        metadata={
            "name": "showWatermark",
            "type": "Attribute",
        },
    )
    view_id: None | str = field(
        default=None,
        metadata={
            "name": "viewId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )


class CapabilityTypeMode(StrEnum):
    ALLOW = "Allow"
    DENY = "Deny"


class CapabilityTypeName(StrEnum):
    ADD_COMMENT = "AddComment"
    AI_ACCESS = "AiAccess"
    CHANGE_HIERARCHY = "ChangeHierarchy"
    CHANGE_PERMISSIONS = "ChangePermissions"
    CONNECT = "Connect"
    DELETE = "Delete"
    EXECUTE = "Execute"
    EXPORT_DATA = "ExportData"
    EXPORT_IMAGE = "ExportImage"
    EXPORT_XML = "ExportXml"
    EXTRACT_REFRESH = "ExtractRefresh"
    FILTER = "Filter"
    OVERWRITE = "Overwrite"
    PROJECT_LEADER = "ProjectLeader"
    PULSE_METRIC_DEFINE = "PulseMetricDefine"
    READ = "Read"
    RUN_EXPLAIN_DATA = "RunExplainData"
    SAVE_AS = "SaveAs"
    SHARE_VIEW = "ShareView"
    VIEW_COMMENTS = "ViewComments"
    VIEW_UNDERLYING_DATA = "ViewUnderlyingData"
    VIZQL_DATA_API_ACCESS = "VizqlDataApiAccess"
    WEB_AUTHORING = "WebAuthoring"
    WEB_AUTHORING_FOR_FLOWS = "WebAuthoringForFlows"
    WRITE = "Write"
    CREATE_REFRESH_METRICS = "CreateRefreshMetrics"


@dataclass(kw_only=True)
class ConnectedApplicationProjectListType:
    class Meta:
        name = "connectedApplicationProjectListType"

    project_id: list[str] = field(
        default_factory=list,
        metadata={
            "name": "projectId",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )


@dataclass(kw_only=True)
class ConnectedApplicationSecretType:
    class Meta:
        name = "connectedApplicationSecretType"

    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    value: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ConnectionCredentialsType:
    class Meta:
        name = "connectionCredentialsType"

    embed: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    o_auth: None | str = field(
        default=None,
        metadata={
            "name": "oAuth",
            "type": "Attribute",
        },
    )
    password: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ConnectionListType:
    class Meta:
        name = "connectionListType"

    connection: list[ConnectionType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ConnectionLuidListType:
    class Meta:
        name = "connectionLuidListType"

    connection_luid: list[str] = field(
        default_factory=list,
        metadata={
            "name": "connectionLuid",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )


@dataclass(kw_only=True)
class ConnectionParamsForAnchorType:
    class Meta:
        name = "connectionParamsForAnchorType"

    base64xml: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class ConnectorType:
    class Meta:
        name = "connectorType"

    class_value: None | str = field(
        default=None,
        metadata={
            "name": "class",
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    version: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"(\d+)((\.)(\d+))*((-)(\d+))*",
        },
    )


class ContentActionTypeAction(StrEnum):
    MOVE_DATABASE_AND_ALL_TABLES = "MoveDatabaseAndAllTables"
    MOVE_DATABASE_ONLY = "MoveDatabaseOnly"


@dataclass(kw_only=True)
class ContentTypeAndIdType:
    class Meta:
        name = "contentTypeAndIdType"

    content_type: None | str = field(
        default=None,
        metadata={
            "name": "contentType",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )


@dataclass(kw_only=True)
class ContentsCountsType:
    class Meta:
        name = "contentsCountsType"

    datasource_count: None | int = field(
        default=None,
        metadata={
            "name": "datasourceCount",
            "type": "Attribute",
        },
    )
    project_count: None | int = field(
        default=None,
        metadata={
            "name": "projectCount",
            "type": "Attribute",
        },
    )
    view_count: None | int = field(
        default=None,
        metadata={
            "name": "viewCount",
            "type": "Attribute",
        },
    )
    workbook_count: None | int = field(
        default=None,
        metadata={
            "name": "workbookCount",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class CreateServerScimConfigRequestType:
    class Meta:
        name = "createServerScimConfigRequestType"

    site_id: list[str] = field(
        default_factory=list,
        metadata={
            "name": "siteId",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    authentication: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    authentication_id: None | str = field(
        default=None,
        metadata={
            "name": "authenticationId",
            "type": "Attribute",
        },
    )
    mode: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "min_length": 1,
            "white_space": "collapse",
        }
    )


@dataclass(kw_only=True)
class CreateServerScimConfigRequestUpdateType:
    class Meta:
        name = "createServerScimConfigRequestUpdateType"

    authentication: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    authentication_id: None | str = field(
        default=None,
        metadata={
            "name": "authenticationId",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    is_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "isEnabled",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class CreateServerScimConfigResponseType:
    class Meta:
        name = "createServerScimConfigResponseType"

    api_token_id: None | str = field(
        default=None,
        metadata={
            "name": "apiTokenId",
            "type": "Attribute",
        },
    )
    authentication: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    authentication_id: None | str = field(
        default=None,
        metadata={
            "name": "authenticationId",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    is_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "isEnabled",
            "type": "Attribute",
        },
    )
    mode: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class CreateServerScimConfigResponseUpdateType:
    class Meta:
        name = "createServerScimConfigResponseUpdateType"

    authentication: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    authentication_id: None | str = field(
        default=None,
        metadata={
            "name": "authenticationId",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    is_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "isEnabled",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )


class DataAlertCreateAlertTypeAlertCondition(StrEnum):
    ABOVE = "above"
    ABOVE_EQUAL = "above-equal"
    BELOW = "below"
    BELOW_EQUAL = "below-equal"
    EQUAL = "equal"


class DataAlertCreateAlertTypeDevice(StrEnum):
    DEFAULT = "default"
    DESKTOP = "desktop"
    PHONE = "phone"
    TABLET = "tablet"


class DataAlertCreateAlertTypeFrequency(StrEnum):
    AS_FREQUENTLY_AS_POSSIBLE = "AsFrequentlyAsPossible"
    DAILY = "Daily"
    HOURLY = "Hourly"
    ONCE = "Once"
    WEEKLY = "Weekly"


class DataAlertCreateAlertTypeVisibility(StrEnum):
    PRIVATE = "private"
    PUBLIC = "public"


class DataAlertTypeFrequency(StrEnum):
    AS_FREQUENTLY_AS_POSSIBLE = "AsFrequentlyAsPossible"
    DAILY = "Daily"
    HOURLY = "Hourly"
    ONCE = "Once"
    WEEKLY = "Weekly"


@dataclass(kw_only=True)
class DataAlertsRecipientType:
    class Meta:
        name = "dataAlertsRecipientType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    last_sent: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "lastSent",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


class DataFreshnessPolicyTypeOption(StrEnum):
    ALWAYS_LIVE = "AlwaysLive"
    FRESH_AT = "FreshAt"
    FRESH_EVERY = "FreshEvery"
    SITE_DEFAULT = "SiteDefault"


@dataclass(kw_only=True)
class DataQualityTriggerType:
    class Meta:
        name = "dataQualityTriggerType"

    active: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    content_id: None | str = field(
        default=None,
        metadata={
            "name": "contentId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    content_type: None | str = field(
        default=None,
        metadata={
            "name": "contentType",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    message: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    severe: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    site_id: None | str = field(
        default=None,
        metadata={
            "name": "siteId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    user_display_name: None | str = field(
        default=None,
        metadata={
            "name": "userDisplayName",
            "type": "Attribute",
        },
    )
    user_id: None | str = field(
        default=None,
        metadata={
            "name": "userId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )


class DataSourceTypeParentType(StrEnum):
    DATA_ROLE = "DataRole"


class DataUpdateConstConditionTypeType(StrEnum):
    BOOLEAN = "boolean"
    DATETIME = "datetime"
    DOUBLE = "double"
    INTEGER = "integer"
    STRING = "string"


class DatabaseTypeType(StrEnum):
    CLOUD_FILE = "CloudFile"
    DATABASE_SERVER = "DatabaseServer"
    FILE = "File"
    WEB_DATA_CONNECTOR = "WebDataConnector"


class DatabaseTypeContentPermissions(StrEnum):
    LOCKED_TO_DATABASE = "LockedToDatabase"
    MANAGED_BY_OWNER = "ManagedByOwner"


@dataclass(kw_only=True)
class DatasourceRevisionMetadataUpdateType:
    class Meta:
        name = "datasourceRevisionMetadataUpdateType"

    notes: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DegradationType:
    class Meta:
        name = "degradationType"

    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    severity: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DomainDirectiveType:
    class Meta:
        name = "domainDirectiveType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    short_name: None | str = field(
        default=None,
        metadata={
            "name": "shortName",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class EdgePoolDomainRequestType:
    class Meta:
        name = "edgePoolDomainRequestType"

    existing_domain_name: None | str = field(
        default=None,
        metadata={
            "name": "existingDomainName",
            "type": "Attribute",
        },
    )
    is_blocked: None | bool = field(
        default=None,
        metadata={
            "name": "isBlocked",
            "type": "Attribute",
        },
    )
    new_domain_name: None | str = field(
        default=None,
        metadata={
            "name": "newDomainName",
            "type": "Attribute",
        },
    )
    new_pool_luid: None | str = field(
        default=None,
        metadata={
            "name": "newPoolLuid",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class EdgePoolDomainType:
    class Meta:
        name = "edgePoolDomainType"

    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    pool_id: None | str = field(
        default=None,
        metadata={
            "name": "poolId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    status: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class EdgePoolType:
    class Meta:
        name = "edgePoolType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class EmbeddingSettingsType:
    class Meta:
        name = "embeddingSettingsType"

    allow_list: None | str = field(
        default=None,
        metadata={
            "name": "allowList",
            "type": "Attribute",
        }
    )
    unrestricted_embedding: None | bool = field(
        default=None,
        metadata={
            "name": "unrestrictedEmbedding",
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class EncryptedKeychainListType:
    class Meta:
        name = "encryptedKeychainListType"

    encrypted_keychain: list[str] = field(
        default_factory=list,
        metadata={
            "name": "encryptedKeychain",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ErrorType:
    class Meta:
        name = "errorType"

    callstack: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    summary: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    detail: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    code: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


class ExplanationTypeType(StrEnum):
    POPULAR = "popular"
    SIMILAR_USERS = "similar_users"


@dataclass(kw_only=True)
class ExtensionUrlStatusType:
    class Meta:
        name = "extensionUrlStatusType"

    status: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ExtensionsSafeListEntry:
    class Meta:
        name = "extensionsSafeListEntry"

    url: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    full_data_allowed: None | bool = field(
        default=None,
        metadata={
            "name": "fullDataAllowed",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    prompt_needed: None | bool = field(
        default=None,
        metadata={
            "name": "promptNeeded",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class ExtensionsServerSettingsType:
    class Meta:
        name = "extensionsServerSettingsType"

    extensions_globally_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "extensionsGloballyEnabled",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    block_list: list[str] = field(
        default_factory=list,
        metadata={
            "name": "blockList",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ExternalAuthorizationServerType:
    class Meta:
        name = "externalAuthorizationServerType"

    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    enabled: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    issuer_url: None | str = field(
        default=None,
        metadata={
            "name": "issuerUrl",
            "type": "Attribute",
        },
    )
    jwks_uri: None | str = field(
        default=None,
        metadata={
            "name": "jwksUri",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


class ExtractTypeType(StrEnum):
    FULL_REFRESH = "FullRefresh"
    INCREMENTAL_REFRESH = "IncrementalRefresh"


class FavoriteTypeType(StrEnum):
    COLLECTION = "collection"
    DATAROLE = "datarole"
    DATASOURCE = "datasource"
    FLOW = "flow"
    METRIC = "metric"
    PROJECT = "project"
    VIEW = "view"
    WORKBOOK = "workbook"


@dataclass(kw_only=True)
class FileUploadType:
    class Meta:
        name = "fileUploadType"

    file_size: None | str = field(
        default=None,
        metadata={
            "name": "fileSize",
            "type": "Attribute",
        },
    )
    max_file_chunk_count: None | int = field(
        default=None,
        metadata={
            "name": "maxFileChunkCount",
            "type": "Attribute",
        },
    )
    upload_session_id: None | str = field(
        default=None,
        metadata={
            "name": "uploadSessionId",
            "type": "Attribute",
            "pattern": r"([0-9]+:[0-9a-fA-F]+)-([0-9]+:[0-9]+)",
        }
    )


@dataclass(kw_only=True)
class FlowOutputStepType:
    class Meta:
        name = "flowOutputStepType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class FlowParameterDomainType:
    class Meta:
        name = "flowParameterDomainType"

    domain_type: None | str = field(
        default=None,
        metadata={
            "name": "domainType",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class FlowParameterListValueListType:
    class Meta:
        name = "flowParameterListValueListType"

    value: list[str] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class FlowParameterRunType:
    class Meta:
        name = "flowParameterRunType"

    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    override_value: None | str = field(
        default=None,
        metadata={
            "name": "overrideValue",
            "type": "Attribute",
        },
    )
    parameter_id: None | str = field(
        default=None,
        metadata={
            "name": "parameterId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )


@dataclass(kw_only=True)
class FlowParameterSpecType:
    class Meta:
        name = "flowParameterSpecType"

    override_value: None | str = field(
        default=None,
        metadata={
            "name": "overrideValue",
            "type": "Attribute",
        },
    )
    parameter_id: None | str = field(
        default=None,
        metadata={
            "name": "parameterId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )


@dataclass(kw_only=True)
class FlowRunFailureReasonType:
    class Meta:
        name = "flowRunFailureReasonType"

    available: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    message: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


class FlowRunSpecTypeRunMode(StrEnum):
    FULL = "full"
    INCREMENTAL = "incremental"


class FlowRunTypeStatus(StrEnum):
    CANCELLED = "Cancelled"
    FAILED = "Failed"
    IN_PROGRESS = "InProgress"
    PENDING = "Pending"
    SUCCESS = "Success"


class FlowWarningsListContainerTypeRunMode(StrEnum):
    FULL = "full"
    INCREMENTAL = "incremental"


class FreshAtScheduleTypeFrequency(StrEnum):
    DAY = "Day"
    MONTH = "Month"
    WEEK = "Week"


class FreshEveryScheduleTypeFrequency(StrEnum):
    DAYS = "Days"
    HOURS = "Hours"
    MINUTES = "Minutes"
    WEEKS = "Weeks"


@dataclass(kw_only=True)
class GenerativeAiRegistrationType:
    class Meta:
        name = "generativeAiRegistrationType"

    domain: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    orgid: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    registered: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    username: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


class HelpEditionType(StrEnum):
    ONLINE = "online"
    SERVER = "server"


class ImportDirectiveTypeGrantLicenseMode(StrEnum):
    ON_LOGIN = "onLogin"
    ON_SYNC = "onSync"


class ImportSourceType(StrEnum):
    ACTIVE_DIRECTORY = "ActiveDirectory"


class IntervalTypeHours(IntEnum):
    VALUE_1 = 1
    VALUE_12 = 12
    VALUE_2 = 2
    VALUE_4 = 4
    VALUE_6 = 6
    VALUE_8 = 8
    VALUE_24 = 24


class IntervalTypeMinutes(IntEnum):
    VALUE_15 = 15
    VALUE_30 = 30
    VALUE_60 = 60


class IntervalTypeValue(StrEnum):
    LAST_DAY = "LastDay"


class IntervalTypeWeekDay(StrEnum):
    FRIDAY = "Friday"
    MONDAY = "Monday"
    SATURDAY = "Saturday"
    SUNDAY = "Sunday"
    THURSDAY = "Thursday"
    TUESDAY = "Tuesday"
    WEDNESDAY = "Wednesday"


class JobTypeMode(StrEnum):
    ASYNCHRONOUS = "Asynchronous"


class JobTypeType(StrEnum):
    BROADCAST_POST = "BroadcastPost"
    CREATE_SITE_USERS_CSV = "CreateSiteUsersCsv"
    EMPTY_RECYCLE_BIN = "EmptyRecycleBin"
    GROUP_SYNC = "GroupSync"
    LINK_USER_IDS_UPDATE = "LinkUserIdsUpdate"
    PUBLISH_DATASOURCE = "PublishDatasource"
    PUBLISH_WORKBOOK = "PublishWorkbook"
    REFRESH_EXTRACT = "RefreshExtract"
    REFRESH_THUMBNAILS = "RefreshThumbnails"
    RESYNC_TCMUSERS_CSV = "ResyncTCMUsersCsv"
    RUN_FLOW = "RunFlow"


@dataclass(kw_only=True)
class LabelCategoryType:
    class Meta:
        name = "labelCategoryType"

    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


class LicensingRoleType(StrEnum):
    GUEST = "Guest"
    INTERACTOR = "Interactor"
    UNLICENSED = "Unlicensed"
    VIEWER = "Viewer"


@dataclass(kw_only=True)
class LinkSiteMigrationType:
    class Meta:
        name = "linkSiteMigrationType"

    site_migration_job_id: None | str = field(
        default=None,
        metadata={
            "name": "siteMigrationJobId",
            "type": "Attribute",
        },
    )
    tenant_id: None | str = field(
        default=None,
        metadata={
            "name": "tenantId",
            "type": "Attribute",
        },
    )


class LinkUserIdptype(StrEnum):
    DEFAULT = "DEFAULT"
    OPEN_ID = "OpenID"
    SAML = "SAML"
    TABLEAU_IDWITH_MFA = "TableauIDWithMFA"


@dataclass(kw_only=True)
class LinkUserOperationResultType:
    class Meta:
        name = "linkUserOperationResultType"

    result_codes: None | str = field(
        default=None,
        metadata={
            "name": "resultCodes",
            "type": "Attribute",
        }
    )
    site_default_language: None | str = field(
        default=None,
        metadata={
            "name": "siteDefaultLanguage",
            "type": "Attribute",
        },
    )
    user_id: None | int = field(
        default=None,
        metadata={
            "name": "userId",
            "type": "Attribute",
        },
    )
    user_luid: None | str = field(
        default=None,
        metadata={
            "name": "userLuid",
            "type": "Attribute",
        },
    )


class LinkUserOperationType(StrEnum):
    ADD_SITE_ROLE = "ADD_SITE_ROLE"
    CREATE_USER_SITE_ROLE = "CREATE_USER_SITE_ROLE"
    DELETE_SITE_ROLE = "DELETE_SITE_ROLE"
    MERGE_SITE_ROLE = "MERGE_SITE_ROLE"
    UNMERGE_SITE_ROLE = "UNMERGE_SITE_ROLE"
    UPDATE_SITE_ROLE = "UPDATE_SITE_ROLE"
    UPDATE_USER_DETAILS = "UPDATE_USER_DETAILS"


@dataclass(kw_only=True)
class LinkUserType:
    class Meta:
        name = "linkUserType"

    email: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    user_management_version: None | int = field(
        default=None,
        metadata={
            "name": "userManagementVersion",
            "type": "Attribute",
        },
    )


class LinkedTaskJobTypeStatus(StrEnum):
    CANCELLED = "Cancelled"
    FAILED = "Failed"
    IN_PROGRESS = "InProgress"
    PENDING = "Pending"
    SUCCESS = "Success"


class LocationTypeType(StrEnum):
    PERSONAL_SPACE = "PersonalSpace"
    PROJECT = "Project"


@dataclass(kw_only=True)
class McpSettingType:
    class Meta:
        name = "mcpSettingType"

    key: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    value: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class MoveToNamedPoolType:
    class Meta:
        name = "moveToNamedPoolType"

    pool_id: None | str = field(
        default=None,
        metadata={
            "name": "poolId",
            "type": "Attribute",
        }
    )


class NotificationPreferenceUpdateStatusTypeStatus(StrEnum):
    FAILED = "Failed"
    SUCCESS = "Success"


@dataclass(kw_only=True)
class OnboardingActionsType:
    class Meta:
        name = "onboardingActionsType"

    action_id: None | str = field(
        default=None,
        metadata={
            "name": "actionId",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    is_completed: None | bool = field(
        default=None,
        metadata={
            "name": "isCompleted",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class PaginationType:
    class Meta:
        name = "paginationType"

    page_number: None | int = field(
        default=None,
        metadata={
            "name": "pageNumber",
            "type": "Attribute",
        }
    )
    page_size: None | int = field(
        default=None,
        metadata={
            "name": "pageSize",
            "type": "Attribute",
        }
    )
    total_available: None | int = field(
        default=None,
        metadata={
            "name": "totalAvailable",
            "type": "Attribute",
        }
    )


class ParentTypeType(StrEnum):
    PROJECT = "Project"


@dataclass(kw_only=True)
class PersonalAccessTokenType:
    class Meta:
        name = "personalAccessTokenType"

    expires_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "expiresAt",
            "type": "Attribute",
        },
    )
    last_used_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "lastUsedAt",
            "type": "Attribute",
        },
    )
    token_guid: None | str = field(
        default=None,
        metadata={
            "name": "tokenGuid",
            "type": "Attribute",
        },
    )
    token_name: None | str = field(
        default=None,
        metadata={
            "name": "tokenName",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class PersonalAccessTokenValidationType:
    class Meta:
        name = "personalAccessTokenValidationType"

    active: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class PersonalAccessTokenWithSecretType:
    class Meta:
        name = "personalAccessTokenWithSecretType"

    expires_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "expiresAt",
            "type": "Attribute",
        },
    )
    secret: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    token_guid: None | str = field(
        default=None,
        metadata={
            "name": "tokenGuid",
            "type": "Attribute",
        },
    )
    token_name: None | str = field(
        default=None,
        metadata={
            "name": "tokenName",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class PersonalSpaceType:
    class Meta:
        name = "personalSpaceType"

    luid: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    owner_luid: None | str = field(
        default=None,
        metadata={
            "name": "ownerLuid",
            "type": "Attribute",
        },
    )
    read_only: None | bool = field(
        default=None,
        metadata={
            "name": "readOnly",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ProductVersion:
    class Meta:
        name = "productVersion"

    value: None | str = field(default=None)
    build: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9]{5}.[0-9]{2}.[0-9]{4}.[0-9]{4}",
        },
    )


@dataclass(kw_only=True)
class ProjectRefInputType:
    class Meta:
        name = "projectRefInputType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        }
    )


@dataclass(kw_only=True)
class ProjectRefType:
    class Meta:
        name = "projectRefType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        }
    )
    is_deleted: None | bool = field(
        default=None,
        metadata={
            "name": "isDeleted",
            "type": "Attribute",
        }
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


class ProjectTypeContentPermissions(StrEnum):
    LOCKED_TO_PROJECT = "LockedToProject"
    LOCKED_TO_PROJECT_WITHOUT_NESTED = "LockedToProjectWithoutNested"
    MANAGED_BY_OWNER = "ManagedByOwner"


@dataclass(kw_only=True)
class PublishToSalesforceInfoType:
    class Meta:
        name = "publishToSalesforceInfoType"

    message: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    status_code: None | int = field(
        default=None,
        metadata={
            "name": "statusCode",
            "type": "Attribute",
        },
    )
    view_luid: None | str = field(
        default=None,
        metadata={
            "name": "viewLuid",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class PublishToSalesforceRequestType:
    class Meta:
        name = "publishToSalesforceRequestType"

    view_luids: list[str] = field(
        default_factory=list,
        metadata={
            "name": "viewLuids",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
        },
    )
    oauth_id: None | int = field(
        default=None,
        metadata={
            "name": "oauthId",
            "type": "Attribute",
        },
    )
    salesforce_app_id: None | str = field(
        default=None,
        metadata={
            "name": "salesforceAppId",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class PublishingLimitsType:
    class Meta:
        name = "publishingLimitsType"

    extracts_required: None | bool = field(
        default=None,
        metadata={
            "name": "extractsRequired",
            "type": "Attribute",
        },
    )
    published_datasource_count: None | int = field(
        default=None,
        metadata={
            "name": "publishedDatasourceCount",
            "type": "Attribute",
        },
    )
    published_datasource_limit: None | int = field(
        default=None,
        metadata={
            "name": "publishedDatasourceLimit",
            "type": "Attribute",
        },
    )
    published_datasources_available: None | int = field(
        default=None,
        metadata={
            "name": "publishedDatasourcesAvailable",
            "type": "Attribute",
        },
    )
    row_limit: None | int = field(
        default=None,
        metadata={
            "name": "rowLimit",
            "type": "Attribute",
        },
    )
    storage_available_mb: None | int = field(
        default=None,
        metadata={
            "name": "storageAvailableMB",
            "type": "Attribute",
        },
    )
    storage_limit_mb: None | int = field(
        default=None,
        metadata={
            "name": "storageLimitMB",
            "type": "Attribute",
        },
    )
    storage_used_mb: None | int = field(
        default=None,
        metadata={
            "name": "storageUsedMB",
            "type": "Attribute",
        },
    )


class RecommendedContentType(StrEnum):
    VIEW = "view"


@dataclass(kw_only=True)
class ResyncTcmuserPayloadType:
    class Meta:
        name = "resyncTCMUserPayloadType"

    resync_job_id: None | str = field(
        default=None,
        metadata={
            "name": "resyncJobId",
            "type": "Attribute",
        }
    )
    tenant_id: None | str = field(
        default=None,
        metadata={
            "name": "tenantId",
            "type": "Attribute",
        }
    )


class RevisionLimitTypeValue(IntEnum):
    VALUE_MINUS_1 = -1


class RoutingRuleProjectsRequestTypeMode(StrEnum):
    ADD = "add"
    REMOVE = "remove"


@dataclass(kw_only=True)
class SalesforceAppType:
    class Meta:
        name = "salesforceAppType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    is_private_app: None | bool = field(
        default=None,
        metadata={
            "name": "isPrivateApp",
            "type": "Attribute",
        },
    )
    label: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    namespace: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    url: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ScheduleLuidListType:
    class Meta:
        name = "scheduleLuidListType"

    schedule_luid: list[str] = field(
        default_factory=list,
        metadata={
            "name": "scheduleLuid",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )


class ScheduleTypeExecutionOrder(StrEnum):
    PARALLEL = "Parallel"
    SERIAL = "Serial"


class ScheduleTypeFrequency(StrEnum):
    DAILY = "Daily"
    HOURLY = "Hourly"
    MONTHLY = "Monthly"
    WEEKLY = "Weekly"


class ScheduleTypeType(StrEnum):
    ACTIVE_DIRECTORY_SYNC = "ActiveDirectorySync"
    DATA_ACCELERATION = "DataAcceleration"
    EXTRACT = "Extract"
    FLOW = "Flow"
    SUBSCRIPTION = "Subscription"


@dataclass(kw_only=True)
class ScimConfigurationType:
    class Meta:
        name = "scimConfigurationType"

    auth_type: None | str = field(
        default=None,
        metadata={
            "name": "authType",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    idp_configuration_id: None | str = field(
        default=None,
        metadata={
            "name": "idpConfigurationId",
            "type": "Attribute",
        },
    )
    is_api_token_active: None | bool = field(
        default=None,
        metadata={
            "name": "isApiTokenActive",
            "type": "Attribute",
        },
    )
    is_owner: None | bool = field(
        default=None,
        metadata={
            "name": "isOwner",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ServerApiTokenType:
    class Meta:
        name = "serverApiTokenType"

    api_token: None | str = field(
        default=None,
        metadata={
            "name": "apiToken",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ServerSettings:
    class Meta:
        name = "serverSettings"

    o_auth_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "oAuthEnabled",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    sheet_image_max_age_floor: None | int = field(
        default=None,
        metadata={
            "name": "sheetImageMaxAgeFloor",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    sheet_image_max_age_ceiling: None | int = field(
        default=None,
        metadata={
            "name": "sheetImageMaxAgeCeiling",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    offline_interaction_supported_phase: None | int = field(
        default=None,
        metadata={
            "name": "offlineInteractionSupportedPhase",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class ServiceTokenType:
    class Meta:
        name = "serviceTokenType"

    ancestor_pat_guid: None | str = field(
        default=None,
        metadata={
            "name": "ancestorPatGuid",
            "type": "Attribute",
        },
    )
    expires_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "expiresAt",
            "type": "Attribute",
        },
    )
    last_used_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "lastUsedAt",
            "type": "Attribute",
        },
    )
    owner_luid: None | str = field(
        default=None,
        metadata={
            "name": "ownerLuid",
            "type": "Attribute",
        },
    )
    status_code: None | int = field(
        default=None,
        metadata={
            "name": "statusCode",
            "type": "Attribute",
        },
    )
    token_guid: None | str = field(
        default=None,
        metadata={
            "name": "tokenGuid",
            "type": "Attribute",
        },
    )
    token_name: None | str = field(
        default=None,
        metadata={
            "name": "tokenName",
            "type": "Attribute",
        },
    )
    token_secret: None | str = field(
        default=None,
        metadata={
            "name": "tokenSecret",
            "type": "Attribute",
        },
    )


class SeverityLevelType(StrEnum):
    CRITICAL = "critical"
    ERROR = "error"
    WARN = "warn"


@dataclass(kw_only=True)
class SiteEncryptionMetadata:
    class Meta:
        name = "siteEncryptionMetadata"

    external_kms_key_description: None | str = field(
        default=None,
        metadata={
            "name": "externalKmsKeyDescription",
            "type": "Attribute",
        },
    )
    external_kms_key_id: None | str = field(
        default=None,
        metadata={
            "name": "externalKmsKeyId",
            "type": "Attribute",
        },
    )
    external_kms_key_modified_date: None | str = field(
        default=None,
        metadata={
            "name": "externalKmsKeyModifiedDate",
            "type": "Attribute",
        },
    )
    external_kms_key_status: None | str = field(
        default=None,
        metadata={
            "name": "externalKmsKeyStatus",
            "type": "Attribute",
        },
    )
    has_external_kms_key: None | bool = field(
        default=None,
        metadata={
            "name": "hasExternalKmsKey",
            "type": "Attribute",
        },
    )
    key_created_date: None | str = field(
        default=None,
        metadata={
            "name": "keyCreatedDate",
            "type": "Attribute",
        },
    )
    key_id: None | str = field(
        default=None,
        metadata={
            "name": "keyId",
            "type": "Attribute",
        },
    )
    key_rotated_date: None | str = field(
        default=None,
        metadata={
            "name": "keyRotatedDate",
            "type": "Attribute",
        },
    )
    key_version_id: None | str = field(
        default=None,
        metadata={
            "name": "keyVersionId",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class SiteOidcconfigurationType:
    class Meta:
        name = "siteOIDCConfigurationType"

    allow_embedded_authentication: None | bool = field(
        default=None,
        metadata={
            "name": "allowEmbeddedAuthentication",
            "type": "Attribute",
        },
    )
    authorization_endpoint: None | str = field(
        default=None,
        metadata={
            "name": "authorizationEndpoint",
            "type": "Attribute",
        },
    )
    client_authentication: None | str = field(
        default=None,
        metadata={
            "name": "clientAuthentication",
            "type": "Attribute",
        },
    )
    client_id: None | str = field(
        default=None,
        metadata={
            "name": "clientId",
            "type": "Attribute",
        },
    )
    client_secret: None | str = field(
        default=None,
        metadata={
            "name": "clientSecret",
            "type": "Attribute",
        },
    )
    custom_scope: None | str = field(
        default=None,
        metadata={
            "name": "customScope",
            "type": "Attribute",
        },
    )
    discovery_endpoint: None | str = field(
        default=None,
        metadata={
            "name": "discoveryEndpoint",
            "type": "Attribute",
        },
    )
    email_address_mapping: None | str = field(
        default=None,
        metadata={
            "name": "emailAddressMapping",
            "type": "Attribute",
        },
    )
    email_mapping: None | str = field(
        default=None,
        metadata={
            "name": "emailMapping",
            "type": "Attribute",
        },
    )
    enabled: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    end_session_endpoint: None | str = field(
        default=None,
        metadata={
            "name": "endSessionEndpoint",
            "type": "Attribute",
        },
    )
    essential_acr_values: None | str = field(
        default=None,
        metadata={
            "name": "essentialAcrValues",
            "type": "Attribute",
        },
    )
    first_name_mapping: None | str = field(
        default=None,
        metadata={
            "name": "firstNameMapping",
            "type": "Attribute",
        },
    )
    full_name_mapping: None | str = field(
        default=None,
        metadata={
            "name": "fullNameMapping",
            "type": "Attribute",
        },
    )
    idp_configuration_id: None | str = field(
        default=None,
        metadata={
            "name": "idpConfigurationId",
            "type": "Attribute",
        },
    )
    idp_configuration_name: None | str = field(
        default=None,
        metadata={
            "name": "idpConfigurationName",
            "type": "Attribute",
        },
    )
    jwks_uri: None | str = field(
        default=None,
        metadata={
            "name": "jwksUri",
            "type": "Attribute",
        },
    )
    known_provider_alias: None | str = field(
        default=None,
        metadata={
            "name": "knownProviderAlias",
            "type": "Attribute",
        },
    )
    last_name_mapping: None | str = field(
        default=None,
        metadata={
            "name": "lastNameMapping",
            "type": "Attribute",
        },
    )
    prompt: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    salesforce_domain: None | str = field(
        default=None,
        metadata={
            "name": "salesforceDomain",
            "type": "Attribute",
        },
    )
    test_login_url: None | str = field(
        default=None,
        metadata={
            "name": "testLoginUrl",
            "type": "Attribute",
        },
    )
    token_endpoint: None | str = field(
        default=None,
        metadata={
            "name": "tokenEndpoint",
            "type": "Attribute",
        },
    )
    use_full_name: None | bool = field(
        default=None,
        metadata={
            "name": "useFullName",
            "type": "Attribute",
        },
    )
    userinfo_endpoint: None | str = field(
        default=None,
        metadata={
            "name": "userinfoEndpoint",
            "type": "Attribute",
        },
    )
    voluntary_acr_values: None | str = field(
        default=None,
        metadata={
            "name": "voluntaryAcrValues",
            "type": "Attribute",
        },
    )


class SiteRoleType(StrEnum):
    CREATOR = "Creator"
    EXPLORER = "Explorer"
    EXPLORER_CAN_PUBLISH = "ExplorerCanPublish"
    GUEST = "Guest"
    SERVER_ADMINISTRATOR = "ServerAdministrator"
    SITE_ADMINISTRATOR_CREATOR = "SiteAdministratorCreator"
    SITE_ADMINISTRATOR_EXPLORER = "SiteAdministratorExplorer"
    SUPPORT_USER = "SupportUser"
    UNLICENSED = "Unlicensed"
    VIEWER = "Viewer"


@dataclass(kw_only=True)
class SiteSettingType:
    class Meta:
        name = "siteSettingType"

    key: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    value: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


class SiteTypeAdminMode(StrEnum):
    CONTENT_AND_USERS = "ContentAndUsers"
    CONTENT_ONLY = "ContentOnly"


class SiteTypeAskDataMode(StrEnum):
    DISABLED_ALWAYS = "DisabledAlways"
    DISABLED_BY_DEFAULT = "DisabledByDefault"


class SiteUserAuthSettingType(StrEnum):
    OPEN_ID = "OpenID"
    SAML = "SAML"
    SERVER_DEFAULT = "ServerDefault"
    TABLEAU_ID_WITH_MFA = "TableauIDWithMFA"


@dataclass(kw_only=True)
class StartingItemIdListType:
    class Meta:
        name = "startingItemIdListType"

    starting_item_id: list[str] = field(
        default_factory=list,
        metadata={
            "name": "startingItemId",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "max_length": 36,
        },
    )


class StatusNoteTypeType(StrEnum):
    COUNT_OF_USERS_ADDED_TO_GROUP = "CountOfUsersAddedToGroup"
    COUNT_OF_USERS_ADDED_TO_SITE = "CountOfUsersAddedToSite"
    COUNT_OF_USERS_IN_ACTIVE_DIRECTORY_GROUP = (
        "CountOfUsersInActiveDirectoryGroup"
    )
    COUNT_OF_USERS_INFORMATION_UPDATED = "CountOfUsersInformationUpdated"
    COUNT_OF_USERS_PROCESSED = "CountOfUsersProcessed"
    COUNT_OF_USERS_REMOVED_FROM_GROUP = "CountOfUsersRemovedFromGroup"
    COUNT_OF_USERS_SITE_ROLE_UPDATED = "CountOfUsersSiteRoleUpdated"
    COUNT_OF_USERS_SKIPPED = "CountOfUsersSkipped"
    COUNT_OF_USERS_UNLICENSED = "CountOfUsersUnlicensed"
    COUNT_OF_USERS_WITH_INSUFFICIENT_LICENSES = (
        "CountOfUsersWithInsufficientLicenses"
    )


@dataclass(kw_only=True)
class StatusType:
    class Meta:
        name = "statusType"

    code: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    result: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


class SubscriptionContentTypeType(StrEnum):
    VIEW = "View"
    WORKBOOK = "Workbook"
    FLOW = "Flow"


@dataclass(kw_only=True)
class SubscriptionJobType:
    class Meta:
        name = "subscriptionJobType"

    notes: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    subscription_id: None | str = field(
        default=None,
        metadata={
            "name": "subscriptionId",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        }
    )
    subscription_subject: None | str = field(
        default=None,
        metadata={
            "name": "subscriptionSubject",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class SuggestionFeedbackType:
    class Meta:
        name = "suggestionFeedbackType"

    biased_toxic_harmful: None | bool = field(
        default=None,
        metadata={
            "name": "biasedToxicHarmful",
            "type": "Attribute",
        },
    )
    feedback: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    feedback_text: None | str = field(
        default=None,
        metadata={
            "name": "feedbackText",
            "type": "Attribute",
        },
    )
    inaccurate: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    inappropriate: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    incomplete: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    other: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    suggestion_id: None | str = field(
        default=None,
        metadata={
            "name": "suggestionId",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class SuggestionType:
    class Meta:
        name = "suggestionType"

    content_id: None | str = field(
        default=None,
        metadata={
            "name": "contentId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    content_type: None | str = field(
        default=None,
        metadata={
            "name": "contentType",
            "type": "Attribute",
        },
    )
    suggestion_id: None | str = field(
        default=None,
        metadata={
            "name": "suggestionId",
            "type": "Attribute",
        },
    )
    suggestion_type: None | str = field(
        default=None,
        metadata={
            "name": "suggestionType",
            "type": "Attribute",
        },
    )
    text: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class TableAnchorType:
    class Meta:
        name = "tableAnchorType"

    full_name: None | str = field(
        default=None,
        metadata={
            "name": "fullName",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class TagType:
    class Meta:
        name = "tagType"

    label: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class TasSiteOauthClientType:
    class Meta:
        name = "tasSiteOAuthClientType"

    client_id: None | str = field(
        default=None,
        metadata={
            "name": "clientId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    enabled: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


class TransactionLevelType(StrEnum):
    DATABASE = "DATABASE"
    TABLE = "TABLE"


@dataclass(kw_only=True)
class UserActionType:
    class Meta:
        name = "userActionType"

    action_id: None | str = field(
        default=None,
        metadata={
            "name": "actionId",
            "type": "Attribute",
        },
    )
    is_completed: None | bool = field(
        default=None,
        metadata={
            "name": "isCompleted",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class UserNotificationsPreferenceType:
    class Meta:
        name = "userNotificationsPreferenceType"

    channel: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    disabled_by_override: None | bool = field(
        default=None,
        metadata={
            "name": "disabledByOverride",
            "type": "Attribute",
        },
    )
    enabled: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    notification_type: None | str = field(
        default=None,
        metadata={
            "name": "notificationType",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ViewListType:
    class Meta:
        name = "viewListType"

    view: list[ViewType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


class ViewerControlledThemeType(StrEnum):
    DARK = "Dark"
    DEFAULT = "Default"
    HIGH_CONTRAST = "HighContrast"


class ViewerControlledVizThemeType(StrEnum):
    DARK = "Dark"
    DEFAULT = "Default"


@dataclass(kw_only=True)
class VirtualConnectionSourceConnectionType:
    class Meta:
        name = "virtualConnectionSourceConnectionType"

    connection_id: None | str = field(
        default=None,
        metadata={
            "name": "connectionId",
            "type": "Attribute",
        },
    )
    database: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    db_class: None | str = field(
        default=None,
        metadata={
            "name": "dbClass",
            "type": "Attribute",
        },
    )
    port: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    server: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    username: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class WarningType:
    class Meta:
        name = "warningType"

    error_code: None | str = field(
        default=None,
        metadata={
            "name": "errorCode",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    message: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


class WebhookDestinationHttpTypeMethod(StrEnum):
    POST = "POST"


@dataclass(kw_only=True)
class WebhookSourceEventDatasourceCreatedType:
    class Meta:
        name = "webhookSourceEventDatasourceCreatedType"


@dataclass(kw_only=True)
class WebhookSourceEventDatasourceDeletedType:
    class Meta:
        name = "webhookSourceEventDatasourceDeletedType"


@dataclass(kw_only=True)
class WebhookSourceEventDatasourceRefreshFailedType:
    class Meta:
        name = "webhookSourceEventDatasourceRefreshFailedType"


@dataclass(kw_only=True)
class WebhookSourceEventDatasourceRefreshStartedType:
    class Meta:
        name = "webhookSourceEventDatasourceRefreshStartedType"


@dataclass(kw_only=True)
class WebhookSourceEventDatasourceRefreshSucceededType:
    class Meta:
        name = "webhookSourceEventDatasourceRefreshSucceededType"


@dataclass(kw_only=True)
class WebhookSourceEventDatasourceUpdatedType:
    class Meta:
        name = "webhookSourceEventDatasourceUpdatedType"


@dataclass(kw_only=True)
class WebhookSourceEventFlowCompletedType:
    class Meta:
        name = "webhookSourceEventFlowCompletedType"


@dataclass(kw_only=True)
class WebhookSourceEventLabelCreatedType:
    class Meta:
        name = "webhookSourceEventLabelCreatedType"


@dataclass(kw_only=True)
class WebhookSourceEventLabelDeletedType:
    class Meta:
        name = "webhookSourceEventLabelDeletedType"


@dataclass(kw_only=True)
class WebhookSourceEventLabelUpdatedType:
    class Meta:
        name = "webhookSourceEventLabelUpdatedType"


@dataclass(kw_only=True)
class WebhookSourceEventViewDeletedType:
    class Meta:
        name = "webhookSourceEventViewDeletedType"


@dataclass(kw_only=True)
class WebhookSourceEventWorkbookCreatedType:
    class Meta:
        name = "webhookSourceEventWorkbookCreatedType"


@dataclass(kw_only=True)
class WebhookSourceEventWorkbookDeletedType:
    class Meta:
        name = "webhookSourceEventWorkbookDeletedType"


@dataclass(kw_only=True)
class WebhookSourceEventWorkbookRefreshFailedType:
    class Meta:
        name = "webhookSourceEventWorkbookRefreshFailedType"


@dataclass(kw_only=True)
class WebhookSourceEventWorkbookRefreshStartedType:
    class Meta:
        name = "webhookSourceEventWorkbookRefreshStartedType"


@dataclass(kw_only=True)
class WebhookSourceEventWorkbookRefreshSucceededType:
    class Meta:
        name = "webhookSourceEventWorkbookRefreshSucceededType"


@dataclass(kw_only=True)
class WebhookSourceEventWorkbookUpdatedType:
    class Meta:
        name = "webhookSourceEventWorkbookUpdatedType"


@dataclass(kw_only=True)
class WebhookTestResultType:
    class Meta:
        name = "webhookTestResultType"

    body: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    status: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class WorkbookRevisionMetadataUpdateType:
    class Meta:
        name = "workbookRevisionMetadataUpdateType"

    notes: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class AuthFederationConnectorListType:
    class Meta:
        name = "authFederationConnectorListType"

    connector: list[AuthFederationConnectorType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class BackgroundJobType:
    class Meta:
        name = "backgroundJobType"

    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    ended_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "endedAt",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    job_type: None | str = field(
        default=None,
        metadata={
            "name": "jobType",
            "type": "Attribute",
        },
    )
    priority: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    started_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "startedAt",
            "type": "Attribute",
        },
    )
    status: None | BackgroundJobTypeStatus = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    subtitle: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    title: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class BridgeClientListType:
    class Meta:
        name = "bridgeClientListType"

    bridge_client: list[BridgeClientType] = field(
        default_factory=list,
        metadata={
            "name": "bridgeClient",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class BridgeClientMoveRequestType:
    class Meta:
        name = "bridgeClientMoveRequestType"

    move_to_default_pool: None | bool = field(
        default=None,
        metadata={
            "name": "moveToDefaultPool",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    move_to_named_pool: None | MoveToNamedPoolType = field(
        default=None,
        metadata={
            "name": "moveToNamedPool",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    move_to_unassigned: None | bool = field(
        default=None,
        metadata={
            "name": "moveToUnassigned",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class BridgeDomainRequestType:
    class Meta:
        name = "bridgeDomainRequestType"

    bridge_domain: None | EdgePoolDomainType = field(
        default=None,
        metadata={
            "name": "bridgeDomain",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class CapabilityType:
    class Meta:
        name = "capabilityType"

    mode: None | CapabilityTypeMode = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    name: None | CapabilityTypeName = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class ConnectedApplicationType:
    class Meta:
        name = "connectedApplicationType"

    secret: list[ConnectedApplicationSecretType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "max_occurs": 2,
        },
    )
    project_ids: None | ConnectedApplicationProjectListType = field(
        default=None,
        metadata={
            "name": "projectIds",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    client_id: None | str = field(
        default=None,
        metadata={
            "name": "clientId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    domain_safelist: None | str = field(
        default=None,
        metadata={
            "name": "domainSafelist",
            "type": "Attribute",
        },
    )
    enabled: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    project_id: None | str = field(
        default=None,
        metadata={
            "name": "projectId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    unrestricted_embedding: None | bool = field(
        default=None,
        metadata={
            "name": "unrestrictedEmbedding",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ConnectorListType:
    class Meta:
        name = "connectorListType"

    connector: list[ConnectorType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    include_all: None | bool = field(
        default=None,
        metadata={
            "name": "includeAll",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ContentActionType:
    class Meta:
        name = "contentActionType"

    action: None | ContentActionTypeAction = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class ContentListType:
    class Meta:
        name = "contentListType"

    content: list[ContentTypeAndIdType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
        },
    )


@dataclass(kw_only=True)
class DataAccelerationInfoType:
    class Meta:
        name = "dataAccelerationInfoType"

    accelerate_now: None | bool = field(
        default=None,
        metadata={
            "name": "accelerateNow",
            "type": "Attribute",
        },
    )
    acceleration_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "accelerationEnabled",
            "type": "Attribute",
        },
    )
    acceleration_status: None | AccelerationStatusType = field(
        default=None,
        metadata={
            "name": "accelerationStatus",
            "type": "Attribute",
        },
    )
    last_updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "lastUpdatedAt",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DataAlertUpdateStatusType:
    class Meta:
        name = "dataAlertUpdateStatusType"

    error: None | ErrorType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    success: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DataAlertsRecipientListType:
    class Meta:
        name = "dataAlertsRecipientListType"

    recipient: list[DataAlertsRecipientType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DataQualityTriggerListType:
    class Meta:
        name = "dataQualityTriggerListType"

    data_quality_trigger: list[DataQualityTriggerType] = field(
        default_factory=list,
        metadata={
            "name": "dataQualityTrigger",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DataUpdateConstConditionType:
    class Meta:
        name = "dataUpdateConstConditionType"

    type_value: None | DataUpdateConstConditionTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    v: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class DatabaseAnchorRequestType:
    class Meta:
        name = "databaseAnchorRequestType"

    connection_params: None | ConnectionParamsForAnchorType = field(
        default=None,
        metadata={
            "name": "connectionParams",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    datasource_formatted_name: None | str = field(
        default=None,
        metadata={
            "name": "datasourceFormattedName",
            "type": "Attribute",
        },
    )
    datasource_name: None | str = field(
        default=None,
        metadata={
            "name": "datasourceName",
            "type": "Attribute",
        },
    )
    is_archived: None | bool = field(
        default=None,
        metadata={
            "name": "isArchived",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DegradationListType:
    class Meta:
        name = "degradationListType"

    downgraded_feature: list[DegradationType] = field(
        default_factory=list,
        metadata={
            "name": "downgradedFeature",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DomainDirectiveListType:
    class Meta:
        name = "domainDirectiveListType"

    domain: list[DomainDirectiveType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class EdgePoolDomainTypeList:
    class Meta:
        name = "edgePoolDomainTypeList"

    domain: list[EdgePoolDomainType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class EdgePoolRequestType:
    class Meta:
        name = "edgePoolRequestType"

    pool: None | EdgePoolType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class ExtensionsSiteSettingsType:
    class Meta:
        name = "extensionsSiteSettingsType"

    extensions_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "extensionsEnabled",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    use_default_setting: None | bool = field(
        default=None,
        metadata={
            "name": "useDefaultSetting",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    allow_trusted: None | bool = field(
        default=None,
        metadata={
            "name": "allowTrusted",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    include_sandboxed: None | bool = field(
        default=None,
        metadata={
            "name": "includeSandboxed",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    include_tableau_built: None | bool = field(
        default=None,
        metadata={
            "name": "includeTableauBuilt",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    include_partner_built: None | bool = field(
        default=None,
        metadata={
            "name": "includePartnerBuilt",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    safe_list: list[ExtensionsSafeListEntry] = field(
        default_factory=list,
        metadata={
            "name": "safeList",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ExternalAuthorizationServerListType:
    class Meta:
        name = "externalAuthorizationServerListType"

    external_authorization_server: list[ExternalAuthorizationServerType] = (
        field(
            default_factory=list,
            metadata={
                "name": "externalAuthorizationServer",
                "type": "Element",
                "namespace": "http://tableau.com/api",
            },
        )
    )


@dataclass(kw_only=True)
class FavoriteOrderingType:
    class Meta:
        name = "favoriteOrderingType"

    favorite_id: None | str = field(
        default=None,
        metadata={
            "name": "favoriteId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        }
    )
    favorite_id_move_after: None | str = field(
        default=None,
        metadata={
            "name": "favoriteIdMoveAfter",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        }
    )
    favorite_type: None | FavoriteTypeType = field(
        default=None,
        metadata={
            "name": "favoriteType",
            "type": "Attribute",
        }
    )
    favorite_type_move_after: None | FavoriteTypeType = field(
        default=None,
        metadata={
            "name": "favoriteTypeMoveAfter",
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class FlowOutputStepListType:
    class Meta:
        name = "flowOutputStepListType"

    flow_output_step: list[FlowOutputStepType] = field(
        default_factory=list,
        metadata={
            "name": "flowOutputStep",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class FlowParameterAnyDomainType(FlowParameterDomainType):
    class Meta:
        name = "flowParameterAnyDomainType"


@dataclass(kw_only=True)
class FlowParameterBinaryDomainType(FlowParameterDomainType):
    class Meta:
        name = "flowParameterBinaryDomainType"


@dataclass(kw_only=True)
class FlowParameterListDomainType(FlowParameterDomainType):
    class Meta:
        name = "flowParameterListDomainType"

    values: None | FlowParameterListValueListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class FlowParameterRangeDomainType(FlowParameterDomainType):
    class Meta:
        name = "flowParameterRangeDomainType"

    date_value_increment: None | str = field(
        default=None,
        metadata={
            "name": "dateValueIncrement",
            "type": "Attribute",
        },
    )
    max_value: None | str = field(
        default=None,
        metadata={
            "name": "maxValue",
            "type": "Attribute",
        },
    )
    min_value: None | str = field(
        default=None,
        metadata={
            "name": "minValue",
            "type": "Attribute",
        },
    )
    step_size: None | str = field(
        default=None,
        metadata={
            "name": "stepSize",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class FlowParameterRunListType:
    class Meta:
        name = "flowParameterRunListType"

    parameter_runs: list[FlowParameterRunType] = field(
        default_factory=list,
        metadata={
            "name": "parameterRuns",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class FlowParameterSystemDomainType(FlowParameterDomainType):
    class Meta:
        name = "flowParameterSystemDomainType"


@dataclass(kw_only=True)
class FlowParameterType:
    class Meta:
        name = "flowParameterType"

    domain: None | FlowParameterDomainType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    is_required: None | bool = field(
        default=None,
        metadata={
            "name": "isRequired",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )
    value: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class FlowRunSpecType:
    class Meta:
        name = "flowRunSpecType"

    flow_output_steps: None | FlowRunSpecType.FlowOutputSteps = field(
        default=None,
        metadata={
            "name": "flowOutputSteps",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    flow_parameter_specs: None | FlowRunSpecType.FlowParameterSpecs = field(
        default=None,
        metadata={
            "name": "flowParameterSpecs",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    flow_id: None | str = field(
        default=None,
        metadata={
            "name": "flowId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    run_mode: None | FlowRunSpecTypeRunMode = field(
        default=None,
        metadata={
            "name": "runMode",
            "type": "Attribute",
        },
    )

    @dataclass(kw_only=True)
    class FlowOutputSteps:
        flow_output_step: list[FlowOutputStepType] = field(
            default_factory=list,
            metadata={
                "name": "flowOutputStep",
                "type": "Element",
                "namespace": "http://tableau.com/api",
                "min_occurs": 1,
            },
        )

    @dataclass(kw_only=True)
    class FlowParameterSpecs:
        flow_parameter_spec: list[FlowParameterSpecType] = field(
            default_factory=list,
            metadata={
                "name": "flowParameterSpec",
                "type": "Element",
                "namespace": "http://tableau.com/api",
                "min_occurs": 1,
            },
        )


@dataclass(kw_only=True)
class FreshEveryScheduleType:
    class Meta:
        name = "freshEveryScheduleType"

    frequency: None | FreshEveryScheduleTypeFrequency = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    value: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class GroupInfoType:
    class Meta:
        name = "groupInfoType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    minimum_site_role: None | SiteRoleType = field(
        default=None,
        metadata={
            "name": "minimumSiteRole",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class ImportDirectiveType:
    class Meta:
        name = "importDirectiveType"

    domain_name: None | str = field(
        default=None,
        metadata={
            "name": "domainName",
            "type": "Attribute",
        }
    )
    grant_license_mode: None | ImportDirectiveTypeGrantLicenseMode = field(
        default=None,
        metadata={
            "name": "grantLicenseMode",
            "type": "Attribute",
        }
    )
    site_role: None | SiteRoleType = field(
        default=None,
        metadata={
            "name": "siteRole",
            "type": "Attribute",
        }
    )
    source: None | ImportSourceType = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class IntervalType:
    class Meta:
        name = "intervalType"

    hours: None | IntervalTypeHours = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    minutes: None | IntervalTypeMinutes = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    month_day: None | int | IntervalTypeValue = field(
        default=None,
        metadata={
            "name": "monthDay",
            "type": "Attribute",
        },
    )
    week_day: None | IntervalTypeWeekDay = field(
        default=None,
        metadata={
            "name": "weekDay",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class LabelCategoryListType:
    class Meta:
        name = "labelCategoryListType"

    label_category: list[LabelCategoryType] = field(
        default_factory=list,
        metadata={
            "name": "labelCategory",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class LinkUserExecutionContextType:
    class Meta:
        name = "linkUserExecutionContextType"

    content_url: None | str = field(
        default=None,
        metadata={
            "name": "contentUrl",
            "type": "Attribute",
        }
    )
    initiator_id: None | str = field(
        default=None,
        metadata={
            "name": "initiatorId",
            "type": "Attribute",
        },
    )
    operation_type: None | LinkUserOperationType = field(
        default=None,
        metadata={
            "name": "operationType",
            "type": "Attribute",
        },
    )
    site_id: None | str = field(
        default=None,
        metadata={
            "name": "siteId",
            "type": "Attribute",
        }
    )
    site_name: None | str = field(
        default=None,
        metadata={
            "name": "siteName",
            "type": "Attribute",
        }
    )
    tenant_id: None | str = field(
        default=None,
        metadata={
            "name": "tenantId",
            "type": "Attribute",
        }
    )
    user_id: None | str = field(
        default=None,
        metadata={
            "name": "userId",
            "type": "Attribute",
        }
    )
    user_name: None | str = field(
        default=None,
        metadata={
            "name": "userName",
            "type": "Attribute",
        }
    )
    user_sync_id: None | str = field(
        default=None,
        metadata={
            "name": "userSyncId",
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class LinkUserSiteRoleType:
    class Meta:
        name = "linkUserSiteRoleType"

    auth_details: None | AuthDetailsType = field(
        default=None,
        metadata={
            "name": "authDetails",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    idp: None | LinkUserIdptype = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    idp_configuration_id: None | str = field(
        default=None,
        metadata={
            "name": "idpConfigurationId",
            "type": "Attribute",
        },
    )
    site_id: None | str = field(
        default=None,
        metadata={
            "name": "siteId",
            "type": "Attribute",
        }
    )
    site_role: None | SiteRoleType = field(
        default=None,
        metadata={
            "name": "siteRole",
            "type": "Attribute",
        },
    )
    user_management_version: None | int = field(
        default=None,
        metadata={
            "name": "userManagementVersion",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class LinkedTaskJobType:
    class Meta:
        name = "linkedTaskJobType"

    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    ended_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "endedAt",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    linked_task_id: None | str = field(
        default=None,
        metadata={
            "name": "linkedTaskId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    started_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "startedAt",
            "type": "Attribute",
        },
    )
    status: None | LinkedTaskJobTypeStatus = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class LocationType:
    class Meta:
        name = "locationType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | LocationTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class McpSiteSettingsType:
    class Meta:
        name = "mcpSiteSettingsType"

    settings: list[McpSettingType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class NotificationPreferenceUpdateStatusType:
    class Meta:
        name = "notificationPreferenceUpdateStatusType"

    status: None | NotificationPreferenceUpdateStatusTypeStatus = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    user_notifications_preference: None | UserNotificationsPreferenceType = field(
        default=None,
        metadata={
            "name": "userNotificationsPreference",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    error: None | ErrorType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class Onboarding:
    class Meta:
        name = "onboarding"

    actions: list[OnboardingActionsType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ParentType:
    class Meta:
        name = "parentType"

    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        }
    )
    type_value: None | ParentTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class PersonalAccessTokenListType:
    class Meta:
        name = "personalAccessTokenListType"

    personal_access_token: list[PersonalAccessTokenType] = field(
        default_factory=list,
        metadata={
            "name": "personalAccessToken",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class PolicyType:
    class Meta:
        name = "policyType"

    value_list: list[str] = field(
        default_factory=list,
        metadata={
            "name": "valueList",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
        },
    )
    enabled: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    severity: None | SeverityLevelType = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class PublishToSalesforceBatchType:
    class Meta:
        name = "publishToSalesforceBatchType"

    publish_to_salesforce_info: list[PublishToSalesforceInfoType] = field(
        default_factory=list,
        metadata={
            "name": "publishToSalesforceInfo",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
        },
    )
    has_errors: None | bool = field(
        default=None,
        metadata={
            "name": "hasErrors",
            "type": "Attribute",
        },
    )
    salesforce_app_url: None | str = field(
        default=None,
        metadata={
            "name": "salesforceAppUrl",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ResourceList:
    class Meta:
        name = "resourceList"

    resource: list[ContentTypeAndIdType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
        },
    )


@dataclass(kw_only=True)
class RoutingRuleProjectsRequestType:
    class Meta:
        name = "routingRuleProjectsRequestType"

    project: list[ProjectRefInputType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
        },
    )
    mode: None | RoutingRuleProjectsRequestTypeMode = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class RoutingRuleRequestType:
    class Meta:
        name = "routingRuleRequestType"

    project: list[ProjectRefInputType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    domain: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    is_blocked: None | bool = field(
        default=None,
        metadata={
            "name": "isBlocked",
            "type": "Attribute",
        },
    )
    pool_id: None | str = field(
        default=None,
        metadata={
            "name": "poolId",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class RoutingRuleType:
    class Meta:
        name = "routingRuleType"

    project: list[ProjectRefType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        }
    )
    domain: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        }
    )
    is_blocked: None | bool = field(
        default=None,
        metadata={
            "name": "isBlocked",
            "type": "Attribute",
        }
    )
    pool_id: None | str = field(
        default=None,
        metadata={
            "name": "poolId",
            "type": "Attribute",
        },
    )
    pool_name: None | str = field(
        default=None,
        metadata={
            "name": "poolName",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class SalesforceAppListType:
    class Meta:
        name = "salesforceAppListType"

    salesforce_app: list[SalesforceAppType] = field(
        default_factory=list,
        metadata={
            "name": "salesforceApp",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
        },
    )
    next_page_token: None | str = field(
        default=None,
        metadata={
            "name": "nextPageToken",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ScimConfigurationListType:
    class Meta:
        name = "scimConfigurationListType"

    scim_configuration: list[ScimConfigurationType] = field(
        default_factory=list,
        metadata={
            "name": "scimConfiguration",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ServerInfo:
    class Meta:
        name = "serverInfo"

    product_version: None | ProductVersion = field(
        default=None,
        metadata={
            "name": "productVersion",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    prep_conductor_version: None | str = field(
        default=None,
        metadata={
            "name": "prepConductorVersion",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    rest_api_version: None | str = field(
        default=None,
        metadata={
            "name": "restApiVersion",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "pattern": r"[0-9]{5}.[0-9]{2}.[0-9]{4}.[0-9]{4}",
        }
    )
    platform: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    server_settings: None | ServerSettings = field(
        default=None,
        metadata={
            "name": "serverSettings",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    help_edition: None | HelpEditionType = field(
        default=None,
        metadata={
            "name": "helpEdition",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ServiceTokenListType:
    class Meta:
        name = "serviceTokenListType"

    service_token: list[ServiceTokenType] = field(
        default_factory=list,
        metadata={
            "name": "serviceToken",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    has_errors: None | bool = field(
        default=None,
        metadata={
            "name": "hasErrors",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class SiteAuthConfigurationType:
    class Meta:
        name = "siteAuthConfigurationType"

    auth_setting: None | SiteUserAuthSettingType = field(
        default=None,
        metadata={
            "name": "authSetting",
            "type": "Attribute",
        },
    )
    enabled: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    idp_configuration_id: None | str = field(
        default=None,
        metadata={
            "name": "idpConfigurationId",
            "type": "Attribute",
        },
    )
    idp_configuration_name: None | str = field(
        default=None,
        metadata={
            "name": "idpConfigurationName",
            "type": "Attribute",
        },
    )
    known_provider_alias: None | str = field(
        default=None,
        metadata={
            "name": "knownProviderAlias",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class SiteOidcconfigurationListType:
    class Meta:
        name = "siteOIDCConfigurationListType"

    site_oidcconfiguration: list[SiteOidcconfigurationType] = field(
        default_factory=list,
        metadata={
            "name": "siteOIDCConfiguration",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class SiteType:
    class Meta:
        name = "siteType"

    usage: None | SiteType.Usage = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    settings: list[EmbeddingSettingsType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    site_settings: list[SiteSettingType] = field(
        default_factory=list,
        metadata={
            "name": "siteSettings",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    admin_insights_publish_frequency: None | int = field(
        default=None,
        metadata={
            "name": "adminInsightsPublishFrequency",
            "type": "Attribute",
        },
    )
    admin_mode: None | SiteTypeAdminMode = field(
        default=None,
        metadata={
            "name": "adminMode",
            "type": "Attribute",
        },
    )
    allow_subscription_attachments: None | bool = field(
        default=None,
        metadata={
            "name": "allowSubscriptionAttachments",
            "type": "Attribute",
        },
    )
    ask_data_mode: None | SiteTypeAskDataMode = field(
        default=None,
        metadata={
            "name": "askDataMode",
            "type": "Attribute",
        },
    )
    attribute_capture_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "attributeCaptureEnabled",
            "type": "Attribute",
        },
    )
    authoring_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "authoringEnabled",
            "type": "Attribute",
        },
    )
    auto_extract_refresh_monitoring_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "autoExtractRefreshMonitoringEnabled",
            "type": "Attribute",
        },
    )
    auto_flow_run_monitoring_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "autoFlowRunMonitoringEnabled",
            "type": "Attribute",
        },
    )
    auto_suspend_refresh_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "autoSuspendRefreshEnabled",
            "type": "Attribute",
        },
    )
    auto_suspend_refresh_inactivity_window: None | int = field(
        default=None,
        metadata={
            "name": "autoSuspendRefreshInactivityWindow",
            "type": "Attribute",
        },
    )
    block_non_extract_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "blockNonExtractEnabled",
            "type": "Attribute",
        },
    )
    cache_warmup_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "cacheWarmupEnabled",
            "type": "Attribute",
        },
    )
    catalog_obfuscation_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "catalogObfuscationEnabled",
            "type": "Attribute",
        },
    )
    cataloging_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "catalogingEnabled",
            "type": "Attribute",
        },
    )
    cmek_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "cmekEnabled",
            "type": "Attribute",
        },
    )
    commenting_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "commentingEnabled",
            "type": "Attribute",
        },
    )
    commenting_mentions_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "commentingMentionsEnabled",
            "type": "Attribute",
        },
    )
    content_migration_tool_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "contentMigrationToolEnabled",
            "type": "Attribute",
        },
    )
    content_url: None | str = field(
        default=None,
        metadata={
            "name": "contentUrl",
            "type": "Attribute",
        },
    )
    custom_subscription_email: None | str = field(
        default=None,
        metadata={
            "name": "customSubscriptionEmail",
            "type": "Attribute",
        },
    )
    custom_subscription_email_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "customSubscriptionEmailEnabled",
            "type": "Attribute",
        },
    )
    custom_subscription_footer: None | str = field(
        default=None,
        metadata={
            "name": "customSubscriptionFooter",
            "type": "Attribute",
        },
    )
    custom_subscription_footer_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "customSubscriptionFooterEnabled",
            "type": "Attribute",
        },
    )
    dashboard_insights_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "dashboardInsightsEnabled",
            "type": "Attribute",
        },
    )
    dashboard_insights_group_id: None | str = field(
        default=None,
        metadata={
            "name": "dashboardInsightsGroupId",
            "type": "Attribute",
        },
    )
    dashboard_narrative_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "dashboardNarrativeEnabled",
            "type": "Attribute",
        },
    )
    data_acceleration_mode: None | str = field(
        default=None,
        metadata={
            "name": "dataAccelerationMode",
            "type": "Attribute",
        },
    )
    data_alerts_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "dataAlertsEnabled",
            "type": "Attribute",
        },
    )
    data_orientation_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "dataOrientationEnabled",
            "type": "Attribute",
        },
    )
    derived_permissions_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "derivedPermissionsEnabled",
            "type": "Attribute",
        },
    )
    disable_subscriptions: None | bool = field(
        default=None,
        metadata={
            "name": "disableSubscriptions",
            "type": "Attribute",
        },
    )
    dqw_subscriptions_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "dqwSubscriptionsEnabled",
            "type": "Attribute",
        },
    )
    eas_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "easEnabled",
            "type": "Attribute",
        },
    )
    editing_flows_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "editingFlowsEnabled",
            "type": "Attribute",
        },
    )
    einstein_in_flow_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "einsteinInFlowEnabled",
            "type": "Attribute",
        },
    )
    explain_data_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "explainDataEnabled",
            "type": "Attribute",
        },
    )
    explore_in_tableau_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "exploreInTableauEnabled",
            "type": "Attribute",
        },
    )
    extract_encryption_mode: None | str = field(
        default=None,
        metadata={
            "name": "extractEncryptionMode",
            "type": "Attribute",
        },
    )
    flow_auto_save_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "flowAutoSaveEnabled",
            "type": "Attribute",
        },
    )
    flow_federation_strategy_selected_connection_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "flowFederationStrategySelectedConnectionEnabled",
            "type": "Attribute",
        },
    )
    flow_output_subscriptions_data_as_email_attachment_enabled: None | bool = (
        field(
            default=None,
            metadata={
                "name": "flowOutputSubscriptionsDataAsEmailAttachmentEnabled",
                "type": "Attribute",
            },
        )
    )
    flow_output_subscriptions_data_in_email_body_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "flowOutputSubscriptionsDataInEmailBodyEnabled",
            "type": "Attribute",
        },
    )
    flow_output_subscriptions_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "flowOutputSubscriptionsEnabled",
            "type": "Attribute",
        },
    )
    flow_parameters_any_type_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "flowParametersAnyTypeEnabled",
            "type": "Attribute",
        },
    )
    flow_parameters_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "flowParametersEnabled",
            "type": "Attribute",
        },
    )
    flow_parameters_system_type_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "flowParametersSystemTypeEnabled",
            "type": "Attribute",
        },
    )
    flows_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "flowsEnabled",
            "type": "Attribute",
        },
    )
    generative_ai_data_catalog: None | bool = field(
        default=None,
        metadata={
            "name": "generativeAiDataCatalog",
            "type": "Attribute",
        },
    )
    generative_ai_data_catalog_group_id: None | str = field(
        default=None,
        metadata={
            "name": "generativeAiDataCatalogGroupId",
            "type": "Attribute",
        },
    )
    generative_ai_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "generativeAiEnabled",
            "type": "Attribute",
        },
    )
    generative_ai_group_id: None | str = field(
        default=None,
        metadata={
            "name": "generativeAiGroupId",
            "type": "Attribute",
        },
    )
    generative_ai_prep: None | bool = field(
        default=None,
        metadata={
            "name": "generativeAiPrep",
            "type": "Attribute",
        },
    )
    generative_ai_prep_group_id: None | str = field(
        default=None,
        metadata={
            "name": "generativeAiPrepGroupId",
            "type": "Attribute",
        },
    )
    generative_ai_pulse: None | bool = field(
        default=None,
        metadata={
            "name": "generativeAiPulse",
            "type": "Attribute",
        },
    )
    generative_ai_pulse_discover_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "generativeAiPulseDiscoverEnabled",
            "type": "Attribute",
        },
    )
    generative_ai_pulse_discover_group_id: None | str = field(
        default=None,
        metadata={
            "name": "generativeAiPulseDiscoverGroupId",
            "type": "Attribute",
        },
    )
    generative_ai_pulse_external_embeddings_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "generativeAiPulseExternalEmbeddingsEnabled",
            "type": "Attribute",
        },
    )
    generative_ai_pulse_external_embeddings_group_id: None | str = field(
        default=None,
        metadata={
            "name": "generativeAiPulseExternalEmbeddingsGroupId",
            "type": "Attribute",
        },
    )
    generative_ai_web_authoring: None | bool = field(
        default=None,
        metadata={
            "name": "generativeAiWebAuthoring",
            "type": "Attribute",
        },
    )
    generative_ai_web_authoring_group_id: None | str = field(
        default=None,
        metadata={
            "name": "generativeAiWebAuthoringGroupId",
            "type": "Attribute",
        },
    )
    generative_ai_web_authoring_on_prem_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "generativeAiWebAuthoringOnPremEnabled",
            "type": "Attribute",
        },
    )
    group_assertions_connected_apps_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "groupAssertionsConnectedAppsEnabled",
            "type": "Attribute",
        },
    )
    group_assertions_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "groupAssertionsEnabled",
            "type": "Attribute",
        },
    )
    group_assertions_oidcenabled: None | bool = field(
        default=None,
        metadata={
            "name": "groupAssertionsOIDCEnabled",
            "type": "Attribute",
        },
    )
    group_assertions_samlenabled: None | bool = field(
        default=None,
        metadata={
            "name": "groupAssertionsSAMLEnabled",
            "type": "Attribute",
        },
    )
    group_sets_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "groupSetsEnabled",
            "type": "Attribute",
        },
    )
    guest_access_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "guestAccessEnabled",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    idp_configuration_id_for_scim: None | str = field(
        default=None,
        metadata={
            "name": "idpConfigurationIdForScim",
            "type": "Attribute",
        },
    )
    linked_task_run_now_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "linkedTaskRunNowEnabled",
            "type": "Attribute",
        },
    )
    linked_task_scheduling_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "linkedTaskSchedulingEnabled",
            "type": "Attribute",
        },
    )
    login_based_license_management_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "loginBasedLicenseManagementEnabled",
            "type": "Attribute",
        },
    )
    max_service_token_limit_per_user: None | int = field(
        default=None,
        metadata={
            "name": "maxServiceTokenLimitPerUser",
            "type": "Attribute",
        },
    )
    metrics_content_type_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "metricsContentTypeEnabled",
            "type": "Attribute",
        },
    )
    mfa_enforcement_exemption: None | bool = field(
        default=None,
        metadata={
            "name": "mfaEnforcementExemption",
            "type": "Attribute",
        },
    )
    mobile_biometrics_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "mobileBiometricsEnabled",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    named_sharing_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "namedSharingEnabled",
            "type": "Attribute",
        },
    )
    notify_site_admins_on_throttle: None | bool = field(
        default=None,
        metadata={
            "name": "notifySiteAdminsOnThrottle",
            "type": "Attribute",
        },
    )
    personal_space_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "personalSpaceEnabled",
            "type": "Attribute",
        },
    )
    personal_space_storage_quota: None | str = field(
        default=None,
        metadata={
            "name": "personalSpaceStorageQuota",
            "type": "Attribute",
        },
    )
    publish_to_salesforce_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "publishToSalesforceEnabled",
            "type": "Attribute",
        },
    )
    pulse_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "pulseEnabled",
            "type": "Attribute",
        },
    )
    pulse_group_id: None | str = field(
        default=None,
        metadata={
            "name": "pulseGroupId",
            "type": "Attribute",
        },
    )
    pulse_personalized_ranking_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "pulsePersonalizedRankingEnabled",
            "type": "Attribute",
        },
    )
    recycle_bin_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "recycleBinEnabled",
            "type": "Attribute",
        },
    )
    refresh_token_absolute_expiry: None | int = field(
        default=None,
        metadata={
            "name": "refreshTokenAbsoluteExpiry",
            "type": "Attribute",
        },
    )
    request_access_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "requestAccessEnabled",
            "type": "Attribute",
        },
    )
    revision_history_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "revisionHistoryEnabled",
            "type": "Attribute",
        },
    )
    revision_limit: None | int | RevisionLimitTypeValue = field(
        default=None,
        metadata={
            "name": "revisionLimit",
            "type": "Attribute",
            "min_inclusive": 2,
            "max_inclusive": 10000,
        },
    )
    run_now_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "runNowEnabled",
            "type": "Attribute",
        },
    )
    scheduling_flows_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "schedulingFlowsEnabled",
            "type": "Attribute",
        },
    )
    self_service_schedule_for_refresh_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "selfServiceScheduleForRefreshEnabled",
            "type": "Attribute",
        },
    )
    sheet_image_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "sheetImageEnabled",
            "type": "Attribute",
        },
    )
    site_invite_email_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "siteInviteEmailEnabled",
            "type": "Attribute",
        },
    )
    site_prompted_login_flow_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "sitePromptedLoginFlowEnabled",
            "type": "Attribute",
        },
    )
    state: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    storage_quota: None | str = field(
        default=None,
        metadata={
            "name": "storageQuota",
            "type": "Attribute",
        },
    )
    subscribe_others_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "subscribeOthersEnabled",
            "type": "Attribute",
        },
    )
    tag_limit: None | int = field(
        default=None,
        metadata={
            "name": "tagLimit",
            "type": "Attribute",
        },
    )
    tier_creator_capacity: None | int = field(
        default=None,
        metadata={
            "name": "tierCreatorCapacity",
            "type": "Attribute",
            "min_inclusive": 0,
        },
    )
    tier_explorer_capacity: None | int = field(
        default=None,
        metadata={
            "name": "tierExplorerCapacity",
            "type": "Attribute",
            "min_inclusive": 0,
        },
    )
    tier_viewer_capacity: None | int = field(
        default=None,
        metadata={
            "name": "tierViewerCapacity",
            "type": "Attribute",
            "min_inclusive": 0,
        },
    )
    time_zone: None | str = field(
        default=None,
        metadata={
            "name": "timeZone",
            "type": "Attribute",
        },
    )
    use_default_time_zone: None | bool = field(
        default=None,
        metadata={
            "name": "useDefaultTimeZone",
            "type": "Attribute",
        },
    )
    user_quota: None | str = field(
        default=None,
        metadata={
            "name": "userQuota",
            "type": "Attribute",
        },
    )
    user_visibility_mode: None | str = field(
        default=None,
        metadata={
            "name": "userVisibilityMode",
            "type": "Attribute",
        },
    )
    web_extraction_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "webExtractionEnabled",
            "type": "Attribute",
        },
    )
    web_zone_content_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "webZoneContentEnabled",
            "type": "Attribute",
        },
    )
    workflow_extension_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "workflowExtensionEnabled",
            "type": "Attribute",
        },
    )

    @dataclass(kw_only=True)
    class Usage:
        num_creators: None | int = field(
            default=None,
            metadata={
                "name": "numCreators",
                "type": "Attribute",
            },
        )
        num_explorers: None | int = field(
            default=None,
            metadata={
                "name": "numExplorers",
                "type": "Attribute",
            },
        )
        num_users: None | int = field(
            default=None,
            metadata={
                "name": "numUsers",
                "type": "Attribute",
            }
        )
        num_viewers: None | int = field(
            default=None,
            metadata={
                "name": "numViewers",
                "type": "Attribute",
            },
        )
        storage: None | int = field(
            default=None,
            metadata={
                "type": "Attribute",
            }
        )


@dataclass(kw_only=True)
class StatusNoteType:
    class Meta:
        name = "statusNoteType"

    text: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | StatusNoteTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        }
    )
    value: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class SubscriptionContentType:
    class Meta:
        name = "subscriptionContentType"

    custom_view_id: None | str = field(
        default=None,
        metadata={
            "name": "customViewId",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        }
    )
    name: None | object = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    send_if_view_empty: None | bool = field(
        default=None,
        metadata={
            "name": "sendIfViewEmpty",
            "type": "Attribute",
        },
    )
    type_value: None | SubscriptionContentTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class SuggestionListType:
    class Meta:
        name = "suggestionListType"

    suggestion: list[SuggestionType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class TableAnchorListType:
    class Meta:
        name = "tableAnchorListType"

    table_anchor: list[TableAnchorType] = field(
        default_factory=list,
        metadata={
            "name": "tableAnchor",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
        },
    )


@dataclass(kw_only=True)
class TagListType:
    class Meta:
        name = "tagListType"

    tag: list[TagType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class TasSiteOauthClientListType:
    class Meta:
        name = "tasSiteOAuthClientListType"

    tas_site_oauth_client: list[TasSiteOauthClientType] = field(
        default_factory=list,
        metadata={
            "name": "tasSiteOAuthClient",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class UserNotificationsPreferenceListType:
    class Meta:
        name = "userNotificationsPreferenceListType"

    user_notifications_preference: list[UserNotificationsPreferenceType] = (
        field(
            default_factory=list,
            metadata={
                "name": "userNotificationsPreference",
                "type": "Element",
                "namespace": "http://tableau.com/api",
            },
        )
    )


@dataclass(kw_only=True)
class VirtualConnectionConnectionsType:
    class Meta:
        name = "virtualConnectionConnectionsType"

    connection: list[VirtualConnectionSourceConnectionType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class WarningListType:
    class Meta:
        name = "warningListType"

    warning: list[WarningType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class WebhookDestinationHttpType:
    class Meta:
        name = "webhookDestinationHttpType"

    method: None | WebhookDestinationHttpTypeMethod = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    url: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"https?://.+",
        },
    )


@dataclass(kw_only=True)
class WebhookSourceType:
    class Meta:
        name = "webhookSourceType"

    webhook_source_event_datasource_created: (
        None | WebhookSourceEventDatasourceCreatedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-datasource-created",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_datasource_deleted: (
        None | WebhookSourceEventDatasourceDeletedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-datasource-deleted",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_datasource_refresh_failed: (
        None | WebhookSourceEventDatasourceRefreshFailedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-datasource-refresh-failed",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_datasource_refresh_started: (
        None | WebhookSourceEventDatasourceRefreshStartedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-datasource-refresh-started",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_datasource_refresh_succeeded: (
        None | WebhookSourceEventDatasourceRefreshSucceededType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-datasource-refresh-succeeded",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_datasource_updated: (
        None | WebhookSourceEventDatasourceUpdatedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-datasource-updated",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_flow_completed: (
        None | WebhookSourceEventFlowCompletedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-flow-completed",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_label_created: (
        None | WebhookSourceEventLabelCreatedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-label-created",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_label_deleted: (
        None | WebhookSourceEventLabelDeletedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-label-deleted",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_label_updated: (
        None | WebhookSourceEventLabelUpdatedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-label-updated",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_view_deleted: (
        None | WebhookSourceEventViewDeletedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-view-deleted",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_workbook_created: (
        None | WebhookSourceEventWorkbookCreatedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-workbook-created",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_workbook_deleted: (
        None | WebhookSourceEventWorkbookDeletedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-workbook-deleted",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_workbook_refresh_failed: (
        None | WebhookSourceEventWorkbookRefreshFailedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-workbook-refresh-failed",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_workbook_refresh_started: (
        None | WebhookSourceEventWorkbookRefreshStartedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-workbook-refresh-started",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_workbook_refresh_succeeded: (
        None | WebhookSourceEventWorkbookRefreshSucceededType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-workbook-refresh-succeeded",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_source_event_workbook_updated: (
        None | WebhookSourceEventWorkbookUpdatedType
    ) = field(
        default=None,
        metadata={
            "name": "webhook-source-event-workbook-updated",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class AuthFederationConfigType:
    class Meta:
        name = "authFederationConfigType"

    connectors: None | AuthFederationConnectorListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    active_key_id: None | str = field(
        default=None,
        metadata={
            "name": "activeKeyId",
            "type": "Attribute",
        },
    )
    enabled: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    issuer_url: None | str = field(
        default=None,
        metadata={
            "name": "issuerUrl",
            "type": "Attribute",
        },
    )
    token_lifetime_seconds: None | int = field(
        default=None,
        metadata={
            "name": "tokenLifetimeSeconds",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class BackgroundJobListType:
    class Meta:
        name = "backgroundJobListType"

    background_job: list[BackgroundJobType] = field(
        default_factory=list,
        metadata={
            "name": "backgroundJob",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ConnectedApplicationListType:
    class Meta:
        name = "connectedApplicationListType"

    connected_application: list[ConnectedApplicationType] = field(
        default_factory=list,
        metadata={
            "name": "connectedApplication",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ContentLocationRequestType:
    class Meta:
        name = "contentLocationRequestType"

    location: None | LocationType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    content_action: None | ContentActionType = field(
        default=None,
        metadata={
            "name": "contentAction",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    resource_list: None | ResourceList = field(
        default=None,
        metadata={
            "name": "resourceList",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class DataAlertCreateAlertType:
    class Meta:
        name = "dataAlertCreateAlertType"

    recipients: None | DataAlertsRecipientListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    alert_condition: None | DataAlertCreateAlertTypeAlertCondition = field(
        default=None,
        metadata={
            "name": "alertCondition",
            "type": "Attribute",
        },
    )
    alert_threshold: None | str = field(
        default=None,
        metadata={
            "name": "alertThreshold",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    custom_view_id: None | str = field(
        default=None,
        metadata={
            "name": "customViewId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    device: None | DataAlertCreateAlertTypeDevice = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    frequency: None | DataAlertCreateAlertTypeFrequency = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    subject: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    view_id: None | str = field(
        default=None,
        metadata={
            "name": "viewId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    visibility: None | DataAlertCreateAlertTypeVisibility = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    worksheet_name: None | str = field(
        default=None,
        metadata={
            "name": "worksheetName",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DataAlertUpdateStatusListType:
    class Meta:
        name = "dataAlertUpdateStatusListType"

    data_alert_update_status: list[DataAlertUpdateStatusType] = field(
        default_factory=list,
        metadata={
            "name": "dataAlertUpdateStatus",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DataUpdateConditionType:
    class Meta:
        name = "dataUpdateConditionType"

    op: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    source_col: None | str = field(
        default=None,
        metadata={
            "name": "source-col",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    target_col: None | str = field(
        default=None,
        metadata={
            "name": "target-col",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    const: None | DataUpdateConstConditionType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    args: list[DataUpdateConditionType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DatabaseAnchorResponseType:
    class Meta:
        name = "databaseAnchorResponseType"

    table_anchors: None | TableAnchorListType = field(
        default=None,
        metadata={
            "name": "tableAnchors",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    connection_name: None | str = field(
        default=None,
        metadata={
            "name": "connectionName",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )


@dataclass(kw_only=True)
class EdgePoolResponseType:
    class Meta:
        name = "edgePoolResponseType"

    pool: None | EdgePoolType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    domains: None | EdgePoolDomainTypeList = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class FavoriteOrderingListType:
    class Meta:
        name = "favoriteOrderingListType"

    favorite_ordering: list[FavoriteOrderingType] = field(
        default_factory=list,
        metadata={
            "name": "favoriteOrdering",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class FlowParameterListType:
    class Meta:
        name = "flowParameterListType"

    parameter: list[FlowParameterType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class FlowRunType:
    class Meta:
        name = "flowRunType"

    flow_parameter_runs: None | FlowParameterRunListType = field(
        default=None,
        metadata={
            "name": "flowParameterRuns",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    failure_reason: None | FlowRunFailureReasonType = field(
        default=None,
        metadata={
            "name": "failureReason",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    background_job_id: None | str = field(
        default=None,
        metadata={
            "name": "backgroundJobId",
            "type": "Attribute",
        },
    )
    completed_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "completedAt",
            "type": "Attribute",
        },
    )
    flow_id: None | str = field(
        default=None,
        metadata={
            "name": "flowId",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    progress: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    started_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "startedAt",
            "type": "Attribute",
        },
    )
    status: None | FlowRunTypeStatus = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class FlowWarningsListContainerType:
    class Meta:
        name = "flowWarningsListContainerType"

    connection_warnings: None | WarningListType = field(
        default=None,
        metadata={
            "name": "connectionWarnings",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    node_warnings: None | WarningListType = field(
        default=None,
        metadata={
            "name": "nodeWarnings",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    run_mode: None | FlowWarningsListContainerTypeRunMode = field(
        default=None,
        metadata={
            "name": "runMode",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class FrequencyDetailsType:
    class Meta:
        name = "frequencyDetailsType"

    intervals: None | FrequencyDetailsType.Intervals = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    end: None | XmlTime = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    start: None | XmlTime = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )

    @dataclass(kw_only=True)
    class Intervals:
        interval: list[IntervalType] = field(
            default_factory=list,
            metadata={
                "type": "Element",
                "namespace": "http://tableau.com/api",
                "max_occurs": 7,
            },
        )


@dataclass(kw_only=True)
class FreshAtScheduleType:
    class Meta:
        name = "freshAtScheduleType"

    intervals: None | FreshAtScheduleType.Intervals = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    frequency: None | FreshAtScheduleTypeFrequency = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    time: None | XmlTime = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    timezone: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )

    @dataclass(kw_only=True)
    class Intervals:
        interval: list[IntervalType] = field(
            default_factory=list,
            metadata={
                "type": "Element",
                "namespace": "http://tableau.com/api",
                "max_occurs": 31,
            },
        )


@dataclass(kw_only=True)
class GroupInfoListType:
    class Meta:
        name = "groupInfoListType"

    group: list[GroupInfoType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class LabelValueType:
    class Meta:
        name = "labelValueType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    built_in: None | bool = field(
        default=None,
        metadata={
            "name": "builtIn",
            "type": "Attribute",
        },
    )
    category: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    elevated_default: None | bool = field(
        default=None,
        metadata={
            "name": "elevatedDefault",
            "type": "Attribute",
        },
    )
    internal: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class LinkUserPayloadType:
    class Meta:
        name = "linkUserPayloadType"

    user: None | LinkUserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    site_role: None | LinkUserSiteRoleType = field(
        default=None,
        metadata={
            "name": "siteRole",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    source_link_user_id: None | str = field(
        default=None,
        metadata={
            "name": "sourceLinkUserId",
            "type": "Attribute",
        },
    )
    source_tenant_id: None | str = field(
        default=None,
        metadata={
            "name": "sourceTenantId",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class MobileSecuritySettingsPolicyType:
    class Meta:
        name = "mobileSecuritySettingsPolicyType"

    ios_config: None | PolicyType = field(
        default=None,
        metadata={
            "name": "iosConfig",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    android_config: None | PolicyType = field(
        default=None,
        metadata={
            "name": "androidConfig",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    enabled: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )


@dataclass(kw_only=True)
class NotificationsPreferenceUpdateStatusListType:
    class Meta:
        name = "notificationsPreferenceUpdateStatusListType"

    notification_update_status: list[
        NotificationPreferenceUpdateStatusType
    ] = field(
        default_factory=list,
        metadata={
            "name": "notificationUpdateStatus",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class RoutingRuleListType:
    class Meta:
        name = "routingRuleListType"

    routing_rule: list[RoutingRuleType] = field(
        default_factory=list,
        metadata={
            "name": "routingRule",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class SiteAuthConfigurationListType:
    class Meta:
        name = "siteAuthConfigurationListType"

    site_auth_configuration: list[SiteAuthConfigurationType] = field(
        default_factory=list,
        metadata={
            "name": "siteAuthConfiguration",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class SiteListType:
    class Meta:
        name = "siteListType"

    site: list[SiteType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class StatusNoteListType:
    class Meta:
        name = "statusNoteListType"

    status_note: list[StatusNoteType] = field(
        default_factory=list,
        metadata={
            "name": "statusNote",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class TagBatchType:
    class Meta:
        name = "tagBatchType"

    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    contents: None | ContentListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class WebhookDestinationType:
    class Meta:
        name = "webhookDestinationType"

    webhook_destination_http: None | WebhookDestinationHttpType = field(
        default=None,
        metadata={
            "name": "webhook-destination-http",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DataFreshnessPolicyType:
    class Meta:
        name = "dataFreshnessPolicyType"

    fresh_every_schedule: None | FreshEveryScheduleType = field(
        default=None,
        metadata={
            "name": "freshEverySchedule",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    fresh_at_schedule: None | FreshAtScheduleType = field(
        default=None,
        metadata={
            "name": "freshAtSchedule",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    option: None | DataFreshnessPolicyTypeOption = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DataUpdateActionType:
    class Meta:
        name = "dataUpdateActionType"

    condition: None | DataUpdateConditionType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    action: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    source_file: None | str = field(
        default=None,
        metadata={
            "name": "source-file",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_length": 1,
            "max_length": 255,
        },
    )
    source_table: None | str = field(
        default=None,
        metadata={
            "name": "source-table",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    source_schema: None | str = field(
        default=None,
        metadata={
            "name": "source-schema",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    target_table: None | str = field(
        default=None,
        metadata={
            "name": "target-table",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    target_schema: None | str = field(
        default=None,
        metadata={
            "name": "target-schema",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    actions: None | DataUpdateActionType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DatabaseAnchorResponseListType:
    class Meta:
        name = "databaseAnchorResponseListType"

    database_anchor: list[DatabaseAnchorResponseType] = field(
        default_factory=list,
        metadata={
            "name": "databaseAnchor",
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "min_occurs": 1,
        },
    )


@dataclass(kw_only=True)
class EdgePoolResponseTypeList:
    class Meta:
        name = "edgePoolResponseTypeList"

    pool_list: list[EdgePoolResponseType] = field(
        default_factory=list,
        metadata={
            "name": "poolList",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class FlowRunListType:
    class Meta:
        name = "flowRunListType"

    flow_runs: list[FlowRunType] = field(
        default_factory=list,
        metadata={
            "name": "flowRuns",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class LabelValueListType:
    class Meta:
        name = "labelValueListType"

    label_value: list[LabelValueType] = field(
        default_factory=list,
        metadata={
            "name": "labelValue",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class MobileSecuritySettingsListType:
    class Meta:
        name = "mobileSecuritySettingsListType"

    mobile_security_settings: list[MobileSecuritySettingsPolicyType] = field(
        default_factory=list,
        metadata={
            "name": "mobileSecuritySettings",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ScheduleType:
    class Meta:
        name = "scheduleType"

    frequency_details: None | FrequencyDetailsType = field(
        default=None,
        metadata={
            "name": "frequencyDetails",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    end_schedule_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "endScheduleAt",
            "type": "Attribute",
        },
    )
    execution_order: None | ScheduleTypeExecutionOrder = field(
        default=None,
        metadata={
            "name": "executionOrder",
            "type": "Attribute",
        },
    )
    frequency: None | ScheduleTypeFrequency = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    next_run_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "nextRunAt",
            "type": "Attribute",
        },
    )
    priority: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    state: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | ScheduleTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class UserType:
    class Meta:
        name = "userType"

    domain: None | DomainDirectiveType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    groups: None | GroupInfoListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    publishing_limits: None | PublishingLimitsType = field(
        default=None,
        metadata={
            "name": "publishingLimits",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    auth_setting: None | SiteUserAuthSettingType = field(
        default=None,
        metadata={
            "name": "authSetting",
            "type": "Attribute",
        },
    )
    content_admin: None | bool = field(
        default=None,
        metadata={
            "name": "contentAdmin",
            "type": "Attribute",
        },
    )
    email: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    external_auth_user_id: None | str = field(
        default=None,
        metadata={
            "name": "externalAuthUserId",
            "type": "Attribute",
        },
    )
    full_name: None | str = field(
        default=None,
        metadata={
            "name": "fullName",
            "type": "Attribute",
        },
    )
    glsi_minimum_site_role: None | SiteRoleType = field(
        default=None,
        metadata={
            "name": "glsiMinimumSiteRole",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    identifier: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    identity_pool_name: None | str = field(
        default=None,
        metadata={
            "name": "identityPoolName",
            "type": "Attribute",
        },
    )
    identity_pool_uuid: None | str = field(
        default=None,
        metadata={
            "name": "identityPoolUuid",
            "type": "Attribute",
        },
    )
    identity_uuid: None | str = field(
        default=None,
        metadata={
            "name": "identityUuid",
            "type": "Attribute",
        },
    )
    idp_configuration_id: None | str = field(
        default=None,
        metadata={
            "name": "idpConfigurationId",
            "type": "Attribute",
        },
    )
    idp_configuration_name: None | str = field(
        default=None,
        metadata={
            "name": "idpConfigurationName",
            "type": "Attribute",
        },
    )
    language: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    last_login: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "lastLogin",
            "type": "Attribute",
        },
    )
    locale: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    new_user_id: None | str = field(
        default=None,
        metadata={
            "name": "newUserId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    owns_content: None | bool = field(
        default=None,
        metadata={
            "name": "ownsContent",
            "type": "Attribute",
        },
    )
    password: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    publish: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    role: None | LicensingRoleType = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    site_role: None | SiteRoleType = field(
        default=None,
        metadata={
            "name": "siteRole",
            "type": "Attribute",
        },
    )
    suppress_getting_started: None | bool = field(
        default=None,
        metadata={
            "name": "suppressGettingStarted",
            "type": "Attribute",
        },
    )
    viewer_controlled_theme: None | ViewerControlledThemeType = field(
        default=None,
        metadata={
            "name": "viewerControlledTheme",
            "type": "Attribute",
        },
    )
    viewer_controlled_viz_theme: None | ViewerControlledVizThemeType = field(
        default=None,
        metadata={
            "name": "viewerControlledVizTheme",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class CollectionType:
    class Meta:
        name = "collectionType"

    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    permissioned_item_count: None | int = field(
        default=None,
        metadata={
            "name": "permissionedItemCount",
            "type": "Attribute",
        },
    )
    total_item_count: None | int = field(
        default=None,
        metadata={
            "name": "totalItemCount",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    visibility: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ContentItemType:
    class Meta:
        name = "contentItemType"

    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    deleter: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    content_type: None | str = field(
        default=None,
        metadata={
            "name": "contentType",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    is_read_only: None | bool = field(
        default=None,
        metadata={
            "name": "isReadOnly",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    original_path: None | str = field(
        default=None,
        metadata={
            "name": "originalPath",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class CustomViewAsUserDefaultViewResultType:
    class Meta:
        name = "customViewAsUserDefaultViewResultType"

    user: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    error: None | ErrorType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    success: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DataQualityIndicatorType:
    class Meta:
        name = "dataQualityIndicatorType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    active: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    content_id: None | str = field(
        default=None,
        metadata={
            "name": "contentId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    content_type: None | str = field(
        default=None,
        metadata={
            "name": "contentType",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    elevated: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    message: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    user_display_name: None | str = field(
        default=None,
        metadata={
            "name": "userDisplayName",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DataQualityWarningType:
    class Meta:
        name = "dataQualityWarningType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    content_id: None | str = field(
        default=None,
        metadata={
            "name": "contentId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    content_type: None | str = field(
        default=None,
        metadata={
            "name": "contentType",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    is_active: None | bool = field(
        default=None,
        metadata={
            "name": "isActive",
            "type": "Attribute",
        },
    )
    is_severe: None | bool = field(
        default=None,
        metadata={
            "name": "isSevere",
            "type": "Attribute",
        },
    )
    message: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    user_display_name: None | str = field(
        default=None,
        metadata={
            "name": "userDisplayName",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DatabaseType:
    class Meta:
        name = "databaseType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    contact: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    certifier: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    location: None | LocationType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    certification_note: None | str = field(
        default=None,
        metadata={
            "name": "certificationNote",
            "type": "Attribute",
        },
    )
    connection_type: None | str = field(
        default=None,
        metadata={
            "name": "connectionType",
            "type": "Attribute",
        },
    )
    connector_url: None | str = field(
        default=None,
        metadata={
            "name": "connectorUrl",
            "type": "Attribute",
        },
    )
    content_permissions: None | DatabaseTypeContentPermissions = field(
        default=None,
        metadata={
            "name": "contentPermissions",
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    file_extension: None | str = field(
        default=None,
        metadata={
            "name": "fileExtension",
            "type": "Attribute",
        },
    )
    file_id: None | str = field(
        default=None,
        metadata={
            "name": "fileId",
            "type": "Attribute",
        },
    )
    file_path: None | str = field(
        default=None,
        metadata={
            "name": "filePath",
            "type": "Attribute",
        },
    )
    host_name: None | str = field(
        default=None,
        metadata={
            "name": "hostName",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    is_certified: None | bool = field(
        default=None,
        metadata={
            "name": "isCertified",
            "type": "Attribute",
        },
    )
    is_embedded: None | bool = field(
        default=None,
        metadata={
            "name": "isEmbedded",
            "type": "Attribute",
        },
    )
    mime_type: None | str = field(
        default=None,
        metadata={
            "name": "mimeType",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    port: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    provider: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    request_url: None | str = field(
        default=None,
        metadata={
            "name": "requestUrl",
            "type": "Attribute",
        },
    )
    type_value: None | DatabaseTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class LabelType:
    class Meta:
        name = "labelType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    active: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    category: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    content_id: None | str = field(
        default=None,
        metadata={
            "name": "contentId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    content_type: None | str = field(
        default=None,
        metadata={
            "name": "contentType",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    elevated: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    message: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    user_display_name: None | str = field(
        default=None,
        metadata={
            "name": "userDisplayName",
            "type": "Attribute",
        },
    )
    value: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class LensType:
    class Meta:
        name = "lensType"

    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ProjectType:
    class Meta:
        name = "projectType"

    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    contents_counts: None | ContentsCountsType = field(
        default=None,
        metadata={
            "name": "contentsCounts",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    content_permissions: None | ProjectTypeContentPermissions = field(
        default=None,
        metadata={
            "name": "contentPermissions",
            "type": "Attribute",
        },
    )
    controlling_permissions_project_id: None | str = field(
        default=None,
        metadata={
            "name": "controllingPermissionsProjectId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    favorites_total: None | int = field(
        default=None,
        metadata={
            "name": "favoritesTotal",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    parent_project_id: None | str = field(
        default=None,
        metadata={
            "name": "parentProjectId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    top_level_project: None | bool = field(
        default=None,
        metadata={
            "name": "topLevelProject",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    writeable: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class RevisionType:
    class Meta:
        name = "revisionType"

    publisher: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    current: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    deleted: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    published_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "publishedAt",
            "type": "Attribute",
        },
    )
    revision_number: None | int = field(
        default=None,
        metadata={
            "name": "revisionNumber",
            "type": "Attribute",
        },
    )
    size_in_bytes: None | int = field(
        default=None,
        metadata={
            "name": "sizeInBytes",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ScheduleListType:
    class Meta:
        name = "scheduleListType"

    schedule: list[ScheduleType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class SessionType:
    class Meta:
        name = "sessionType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    user: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class SubscriptionType:
    class Meta:
        name = "subscriptionType"

    content: None | SubscriptionContentType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    schedule: None | ScheduleType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    user: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    attach_image: None | bool = field(
        default=None,
        metadata={
            "name": "attachImage",
            "type": "Attribute",
        },
    )
    attach_pdf: None | bool = field(
        default=None,
        metadata={
            "name": "attachPdf",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    message: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    page_orientation: None | str = field(
        default=None,
        metadata={
            "name": "pageOrientation",
            "type": "Attribute",
        },
    )
    page_size_option: None | str = field(
        default=None,
        metadata={
            "name": "pageSizeOption",
            "type": "Attribute",
        },
    )
    refresh_extract_triggered: None | bool = field(
        default=None,
        metadata={
            "name": "refreshExtractTriggered",
            "type": "Attribute",
        },
    )
    subject: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    suspended: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class TableType:
    class Meta:
        name = "tableType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    contact: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    certifier: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    location: None | LocationType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    certification_note: None | str = field(
        default=None,
        metadata={
            "name": "certificationNote",
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    is_certified: None | bool = field(
        default=None,
        metadata={
            "name": "isCertified",
            "type": "Attribute",
        },
    )
    is_embedded: None | bool = field(
        default=None,
        metadata={
            "name": "isEmbedded",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    schema: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class TableauCredentialsType:
    class Meta:
        name = "tableauCredentialsType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    user: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    estimated_time_to_expiration: None | str = field(
        default=None,
        metadata={
            "name": "estimatedTimeToExpiration",
            "type": "Attribute",
        },
    )
    is_uat: None | bool = field(
        default=None,
        metadata={
            "name": "isUat",
            "type": "Attribute",
        },
    )
    jwt: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    password: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    personal_access_token_name: None | str = field(
        default=None,
        metadata={
            "name": "personalAccessTokenName",
            "type": "Attribute",
        },
    )
    personal_access_token_secret: None | str = field(
        default=None,
        metadata={
            "name": "personalAccessTokenSecret",
            "type": "Attribute",
        },
    )
    token: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class UserListType:
    class Meta:
        name = "userListType"

    user: list[UserType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class WebhookType:
    class Meta:
        name = "webhookType"

    webhook_source: None | WebhookSourceType = field(
        default=None,
        metadata={
            "name": "webhook-source",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    webhook_destination: None | WebhookDestinationType = field(
        default=None,
        metadata={
            "name": "webhook-destination",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    event: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    is_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "isEnabled",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    status_change_reason: None | str = field(
        default=None,
        metadata={
            "name": "statusChangeReason",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ContentItemListType:
    class Meta:
        name = "contentItemListType"

    content_item: list[ContentItemType] = field(
        default_factory=list,
        metadata={
            "name": "contentItem",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class CustomViewAsUserDefaultViewResultListType:
    class Meta:
        name = "customViewAsUserDefaultViewResultListType"

    custom_view_as_user_default_view_result: list[
        CustomViewAsUserDefaultViewResultType
    ] = field(
        default_factory=list,
        metadata={
            "name": "customViewAsUserDefaultViewResult",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DataQualityIndicatorListType:
    class Meta:
        name = "dataQualityIndicatorListType"

    data_quality_indicator: list[DataQualityIndicatorType] = field(
        default_factory=list,
        metadata={
            "name": "dataQualityIndicator",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DataQualityWarningListType:
    class Meta:
        name = "dataQualityWarningListType"

    data_quality_warning: list[DataQualityWarningType] = field(
        default_factory=list,
        metadata={
            "name": "dataQualityWarning",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DataSourceType:
    class Meta:
        name = "dataSourceType"

    connections: None | ConnectionListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    connection_credentials: None | ConnectionCredentialsType = field(
        default=None,
        metadata={
            "name": "connectionCredentials",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    location: None | LocationType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    parent_data_source_urls: list[str] = field(
        default_factory=list,
        metadata={
            "name": "parentDataSourceUrls",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    certification_note: None | str = field(
        default=None,
        metadata={
            "name": "certificationNote",
            "type": "Attribute",
        },
    )
    connected_workbooks_count: None | int = field(
        default=None,
        metadata={
            "name": "connectedWorkbooksCount",
            "type": "Attribute",
        },
    )
    content_url: None | str = field(
        default=None,
        metadata={
            "name": "contentUrl",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    database_name: None | str = field(
        default=None,
        metadata={
            "name": "databaseName",
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    encrypt_extracts: None | str = field(
        default=None,
        metadata={
            "name": "encryptExtracts",
            "type": "Attribute",
        },
    )
    favorites_total: None | int = field(
        default=None,
        metadata={
            "name": "favoritesTotal",
            "type": "Attribute",
        },
    )
    has_alert: None | bool = field(
        default=None,
        metadata={
            "name": "hasAlert",
            "type": "Attribute",
        },
    )
    has_extracts: None | bool = field(
        default=None,
        metadata={
            "name": "hasExtracts",
            "type": "Attribute",
        },
    )
    has_semantic_layer_connection: None | bool = field(
        default=None,
        metadata={
            "name": "hasSemanticLayerConnection",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    is_certified: None | bool = field(
        default=None,
        metadata={
            "name": "isCertified",
            "type": "Attribute",
        },
    )
    is_published: None | bool = field(
        default=None,
        metadata={
            "name": "isPublished",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    parent_type: None | DataSourceTypeParentType = field(
        default=None,
        metadata={
            "name": "parentType",
            "type": "Attribute",
        },
    )
    server_name: None | str = field(
        default=None,
        metadata={
            "name": "serverName",
            "type": "Attribute",
        },
    )
    size: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    use_remote_query_agent: None | bool = field(
        default=None,
        metadata={
            "name": "useRemoteQueryAgent",
            "type": "Attribute",
        },
    )
    webpage_url: None | str = field(
        default=None,
        metadata={
            "name": "webpageUrl",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ExplanationType:
    class Meta:
        name = "explanationType"

    users: None | UserListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    type_value: None | ExplanationTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class FlowType:
    class Meta:
        name = "flowType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    parameters: None | FlowParameterListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    file_type: None | str = field(
        default=None,
        metadata={
            "name": "fileType",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    webpage_url: None | str = field(
        default=None,
        metadata={
            "name": "webpageUrl",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class GroupType:
    class Meta:
        name = "groupType"

    domain: None | DomainDirectiveType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    import_value: None | ImportDirectiveType = field(
        default=None,
        metadata={
            "name": "import",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    users: None | UserListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    external_user_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "externalUserEnabled",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    minimum_site_role: None | SiteRoleType = field(
        default=None,
        metadata={
            "name": "minimumSiteRole",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    user_count: None | int = field(
        default=None,
        metadata={
            "name": "userCount",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class LabelListType:
    class Meta:
        name = "labelListType"

    label: list[LabelType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ProjectListType:
    class Meta:
        name = "projectListType"

    project: list[ProjectType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class RevisionListType:
    class Meta:
        name = "revisionListType"

    revision: list[RevisionType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class SessionsType:
    class Meta:
        name = "sessionsType"

    session: list[SessionType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class SubscriptionListType:
    class Meta:
        name = "subscriptionListType"

    subscription: list[SubscriptionType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class VirtualConnectionType:
    class Meta:
        name = "virtualConnectionType"

    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    content: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    warnings: None | WarningListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    certification_note: None | str = field(
        default=None,
        metadata={
            "name": "certificationNote",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    has_extracts: None | bool = field(
        default=None,
        metadata={
            "name": "hasExtracts",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    is_certified: None | bool = field(
        default=None,
        metadata={
            "name": "isCertified",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    started_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "startedAt",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    webpage_url: None | str = field(
        default=None,
        metadata={
            "name": "webpageUrl",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class WebhookListType:
    class Meta:
        name = "webhookListType"

    webhook: list[WebhookType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class WorkbookType:
    class Meta:
        name = "workbookType"

    connections: None | ConnectionListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    connection_credentials: None | ConnectionCredentialsType = field(
        default=None,
        metadata={
            "name": "connectionCredentials",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    location: None | LocationType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    views: None | ViewListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    data_acceleration_config: None | DataAccelerationInfoType = field(
        default=None,
        metadata={
            "name": "dataAccelerationConfig",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    data_freshness_policy: None | DataFreshnessPolicyType = field(
        default=None,
        metadata={
            "name": "dataFreshnessPolicy",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    content_url: None | str = field(
        default=None,
        metadata={
            "name": "contentUrl",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    default_view_id: None | str = field(
        default=None,
        metadata={
            "name": "defaultViewId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    encrypt_extracts: None | str = field(
        default=None,
        metadata={
            "name": "encryptExtracts",
            "type": "Attribute",
        },
    )
    has_extracts: None | bool = field(
        default=None,
        metadata={
            "name": "hasExtracts",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    last_published_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "lastPublishedAt",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    primary_content_url: None | str = field(
        default=None,
        metadata={
            "name": "primaryContentUrl",
            "type": "Attribute",
        },
    )
    recently_viewed: None | bool = field(
        default=None,
        metadata={
            "name": "recentlyViewed",
            "type": "Attribute",
        },
    )
    share_description: None | str = field(
        default=None,
        metadata={
            "name": "shareDescription",
            "type": "Attribute",
        },
    )
    sheet_count: None | int = field(
        default=None,
        metadata={
            "name": "sheetCount",
            "type": "Attribute",
        },
    )
    show_tabs: None | str = field(
        default=None,
        metadata={
            "name": "showTabs",
            "type": "Attribute",
        },
    )
    size: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    thumbnails_group_id: None | str = field(
        default=None,
        metadata={
            "name": "thumbnailsGroupId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    thumbnails_user_id: None | str = field(
        default=None,
        metadata={
            "name": "thumbnailsUserId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    webpage_url: None | str = field(
        default=None,
        metadata={
            "name": "webpageUrl",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ConnectionType:
    class Meta:
        name = "connectionType"

    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    connection_credentials: None | ConnectionCredentialsType = field(
        default=None,
        metadata={
            "name": "connectionCredentials",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    auth_federation_service_account: None | str = field(
        default=None,
        metadata={
            "name": "authFederationServiceAccount",
            "type": "Attribute",
        },
    )
    authentication_type: None | str = field(
        default=None,
        metadata={
            "name": "authenticationType",
            "type": "Attribute",
        },
    )
    db_class: None | str = field(
        default=None,
        metadata={
            "name": "dbClass",
            "type": "Attribute",
        },
    )
    embed_password: None | bool = field(
        default=None,
        metadata={
            "name": "embedPassword",
            "type": "Attribute",
        },
    )
    filename: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    google_sheet_id: None | str = field(
        default=None,
        metadata={
            "name": "googleSheetId",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    instance_url: None | str = field(
        default=None,
        metadata={
            "name": "instanceUrl",
            "type": "Attribute",
        },
    )
    oauth_config_id: None | str = field(
        default=None,
        metadata={
            "name": "oauthConfigId",
            "type": "Attribute",
        },
    )
    password: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    query_tagging_enabled: None | bool = field(
        default=None,
        metadata={
            "name": "queryTaggingEnabled",
            "type": "Attribute",
        },
    )
    scope: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    server_address: None | str = field(
        default=None,
        metadata={
            "name": "serverAddress",
            "type": "Attribute",
        },
    )
    server_port: None | int = field(
        default=None,
        metadata={
            "name": "serverPort",
            "type": "Attribute",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )
    use_oauth_managed_keychain: None | bool = field(
        default=None,
        metadata={
            "name": "useOAuthManagedKeychain",
            "type": "Attribute",
        },
    )
    user_name: None | str = field(
        default=None,
        metadata={
            "name": "userName",
            "type": "Attribute",
        },
    )
    workgroup_auth_mode: None | str = field(
        default=None,
        metadata={
            "name": "workgroupAuthMode",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DataSourceListType:
    class Meta:
        name = "dataSourceListType"

    datasource: list[DataSourceType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    include_all: None | bool = field(
        default=None,
        metadata={
            "name": "includeAll",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ExtractCreationJobType:
    class Meta:
        name = "extractCreationJobType"

    notes: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    job_luid: None | str = field(
        default=None,
        metadata={
            "name": "jobLuid",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class ExtractType:
    class Meta:
        name = "extractType"

    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    virtual_connection: None | VirtualConnectionType = field(
        default=None,
        metadata={
            "name": "virtualConnection",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    priority: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | ExtractTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class FlowListType:
    class Meta:
        name = "flowListType"

    flow: list[FlowType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class GroupListType:
    class Meta:
        name = "groupListType"

    group: list[GroupType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class GroupSetType:
    class Meta:
        name = "groupSetType"

    group: list[GroupType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    group_count: None | int = field(
        default=None,
        metadata={
            "name": "groupCount",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    local_id: None | int = field(
        default=None,
        metadata={
            "name": "localId",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class RunFlowJobType:
    class Meta:
        name = "runFlowJobType"

    notes: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    flow: None | FlowType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    flow_run_id: None | str = field(
        default=None,
        metadata={
            "name": "flowRunId",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class TaskDataAccelerationType:
    class Meta:
        name = "taskDataAccelerationType"

    schedule: None | ScheduleType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    last_run_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "lastRunAt",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    consecutive_failed_count: None | int = field(
        default=None,
        metadata={
            "name": "consecutiveFailedCount",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class TaskRunFlowType:
    class Meta:
        name = "taskRunFlowType"

    schedule: None | ScheduleType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    flow: None | FlowType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    flow_run_spec: None | FlowRunSpecType = field(
        default=None,
        metadata={
            "name": "flowRunSpec",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    consecutive_failed_count: None | int = field(
        default=None,
        metadata={
            "name": "consecutiveFailedCount",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    priority: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ThumbnailsRefreshJobType:
    class Meta:
        name = "thumbnailsRefreshJobType"

    job_luid: None | str = field(
        default=None,
        metadata={
            "name": "jobLuid",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class UpdateUploadedFileJobType:
    class Meta:
        name = "updateUploadedFileJobType"

    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    connection_luid: None | str = field(
        default=None,
        metadata={
            "name": "connectionLuid",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    notes: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )


@dataclass(kw_only=True)
class ViewType:
    class Meta:
        name = "viewType"

    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    usage: None | ViewType.Usage = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    data_acceleration_config: None | DataAccelerationInfoType = field(
        default=None,
        metadata={
            "name": "dataAccelerationConfig",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    location: None | LocationType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    content_url: None | str = field(
        default=None,
        metadata={
            "name": "contentUrl",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    favorites_total: None | int = field(
        default=None,
        metadata={
            "name": "favoritesTotal",
            "type": "Attribute",
        },
    )
    hidden: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    recently_viewed: None | bool = field(
        default=None,
        metadata={
            "name": "recentlyViewed",
            "type": "Attribute",
        },
    )
    sheet_type: None | str = field(
        default=None,
        metadata={
            "name": "sheetType",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    view_url_name: None | str = field(
        default=None,
        metadata={
            "name": "viewUrlName",
            "type": "Attribute",
        },
    )

    @dataclass(kw_only=True)
    class Usage:
        total_view_count: None | int = field(
            default=None,
            metadata={
                "name": "totalViewCount",
                "type": "Attribute",
            }
        )


@dataclass(kw_only=True)
class VirtualConnectionListType:
    class Meta:
        name = "virtualConnectionListType"

    virtual_connection: list[VirtualConnectionType] = field(
        default_factory=list,
        metadata={
            "name": "virtualConnection",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class WorkbookListType:
    class Meta:
        name = "workbookListType"

    workbook: list[WorkbookType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class BroadcastViewType:
    class Meta:
        name = "broadcastViewType"

    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    allow_downloads: None | bool = field(
        default=None,
        metadata={
            "name": "allowDownloads",
            "type": "Attribute",
        },
    )
    show_tabs: None | bool = field(
        default=None,
        metadata={
            "name": "showTabs",
            "type": "Attribute",
        },
    )
    show_watermark: None | bool = field(
        default=None,
        metadata={
            "name": "showWatermark",
            "type": "Attribute",
        },
    )
    url: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class CustomViewType:
    class Meta:
        name = "customViewType"

    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    last_accessed_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "lastAccessedAt",
            "type": "Attribute",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    shared: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class DataAlertType:
    class Meta:
        name = "dataAlertType"

    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    recipients: None | DataAlertsRecipientListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    alert_condition: None | str = field(
        default=None,
        metadata={
            "name": "alertCondition",
            "type": "Attribute",
        },
    )
    alert_threshold: None | str = field(
        default=None,
        metadata={
            "name": "alertThreshold",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    creator_id: None | str = field(
        default=None,
        metadata={
            "name": "creatorId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    frequency: None | DataAlertTypeFrequency = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    public: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    subject: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    suspended: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class ExtractListType:
    class Meta:
        name = "extractListType"

    extract: list[ExtractType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class ExtractRefreshJobType:
    class Meta:
        name = "extractRefreshJobType"

    notes: None | str = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    virtual_connection: None | VirtualConnectionType = field(
        default=None,
        metadata={
            "name": "virtualConnection",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class GranteeCapabilitiesType:
    class Meta:
        name = "granteeCapabilitiesType"

    group: None | GroupType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    group_set: None | GroupSetType = field(
        default=None,
        metadata={
            "name": "groupSet",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    user: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    capabilities: None | GranteeCapabilitiesType.Capabilities = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )

    @dataclass(kw_only=True)
    class Capabilities:
        capability: list[CapabilityType] = field(
            default_factory=list,
            metadata={
                "type": "Element",
                "namespace": "http://tableau.com/api",
                "min_occurs": 1,
            },
        )


@dataclass(kw_only=True)
class GroupSetListType:
    class Meta:
        name = "groupSetListType"

    group_set: list[GroupSetType] = field(
        default_factory=list,
        metadata={
            "name": "groupSet",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class MetricType:
    class Meta:
        name = "metricType"

    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    owner: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    underlying_view: None | ViewType = field(
        default=None,
        metadata={
            "name": "underlyingView",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    description: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    name: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    suspended: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )
    webpage_url: None | str = field(
        default=None,
        metadata={
            "name": "webpageUrl",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class RecentType:
    class Meta:
        name = "recentType"

    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    flow: None | FlowType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class RecommendationDismissalType:
    class Meta:
        name = "recommendationDismissalType"

    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class RecommendationType:
    class Meta:
        name = "recommendationType"

    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    explanation: None | ExplanationType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    content_type: None | RecommendedContentType = field(
        default=None,
        metadata={
            "name": "contentType",
            "type": "Attribute",
        },
    )
    recommended_id: None | str = field(
        default=None,
        metadata={
            "name": "recommendedId",
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    score: None | Decimal = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class TaskExtractRefreshType:
    class Meta:
        name = "taskExtractRefreshType"

    schedule: None | ScheduleType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    virtual_connection: None | VirtualConnectionType = field(
        default=None,
        metadata={
            "name": "virtualConnection",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    starting_item_ids: None | StartingItemIdListType = field(
        default=None,
        metadata={
            "name": "startingItemIds",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    consecutive_failed_count: None | int = field(
        default=None,
        metadata={
            "name": "consecutiveFailedCount",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    incremental: None | bool = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    priority: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    transaction_level: None | TransactionLevelType = field(
        default=None,
        metadata={
            "name": "transactionLevel",
            "type": "Attribute",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class BroadcastViewListType:
    class Meta:
        name = "broadcastViewListType"

    broadcast: list[BroadcastViewType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class CustomViewListType:
    class Meta:
        name = "customViewListType"

    custom_view: list[CustomViewType] = field(
        default_factory=list,
        metadata={
            "name": "customView",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class DataAlertListType:
    class Meta:
        name = "dataAlertListType"

    data_alert: list[DataAlertType] = field(
        default_factory=list,
        metadata={
            "name": "dataAlert",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class FavoriteType:
    class Meta:
        name = "favoriteType"

    collection: None | CollectionType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    flow: None | FlowType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    metric: None | MetricType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    added_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "addedAt",
            "type": "Attribute",
        },
    )
    label: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        }
    )
    parent_project_name: None | str = field(
        default=None,
        metadata={
            "name": "parentProjectName",
            "type": "Attribute",
        },
    )
    position: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    target_owner_name: None | str = field(
        default=None,
        metadata={
            "name": "targetOwnerName",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class JobType:
    class Meta:
        name = "jobType"

    status_notes: None | StatusNoteListType = field(
        default=None,
        metadata={
            "name": "statusNotes",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    update_uploaded_file_job: None | UpdateUploadedFileJobType = field(
        default=None,
        metadata={
            "name": "updateUploadedFileJob",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    extract_refresh_job: None | ExtractRefreshJobType = field(
        default=None,
        metadata={
            "name": "extractRefreshJob",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    subscription_job_type: None | SubscriptionJobType = field(
        default=None,
        metadata={
            "name": "subscriptionJobType",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    run_flow_job_type: None | RunFlowJobType = field(
        default=None,
        metadata={
            "name": "runFlowJobType",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    extract_creation_job: None | ExtractCreationJobType = field(
        default=None,
        metadata={
            "name": "extractCreationJob",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    thumbnails_refresh_job: None | ThumbnailsRefreshJobType = field(
        default=None,
        metadata={
            "name": "thumbnailsRefreshJob",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    completed_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "completedAt",
            "type": "Attribute",
        },
    )
    created_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "createdAt",
            "type": "Attribute",
        },
    )
    finish_code: None | int = field(
        default=None,
        metadata={
            "name": "finishCode",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    mode: None | JobTypeMode = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    progress: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    started_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "startedAt",
            "type": "Attribute",
        },
    )
    type_value: None | JobTypeType = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )
    updated_at: None | XmlDateTime = field(
        default=None,
        metadata={
            "name": "updatedAt",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class MetricListType:
    class Meta:
        name = "metricListType"

    metric: list[MetricType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class PermissionsType:
    class Meta:
        name = "permissionsType"

    parent: None | ParentType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    collection: None | CollectionType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    database: None | DatabaseType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    flow: None | FlowType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    lens: None | LensType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    metric: None | MetricType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    table: None | TableType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    virtual_connection: None | VirtualConnectionType = field(
        default=None,
        metadata={
            "name": "virtualConnection",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    grantee_capabilities: list[GranteeCapabilitiesType] = field(
        default_factory=list,
        metadata={
            "name": "granteeCapabilities",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class RecentListType:
    class Meta:
        name = "recentListType"

    recent: list[RecentType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class RecommendationListType:
    class Meta:
        name = "recommendationListType"

    recommendation: list[RecommendationType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
            "max_occurs": 100,
        },
    )


@dataclass(kw_only=True)
class TaskType:
    class Meta:
        name = "taskType"

    data_acceleration: None | TaskDataAccelerationType = field(
        default=None,
        metadata={
            "name": "dataAcceleration",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    extract_refresh: None | TaskExtractRefreshType = field(
        default=None,
        metadata={
            "name": "extractRefresh",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    flow_run: None | TaskRunFlowType = field(
        default=None,
        metadata={
            "name": "flowRun",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    schedule: None | ScheduleType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    consecutive_failed_count: None | int = field(
        default=None,
        metadata={
            "name": "consecutiveFailedCount",
            "type": "Attribute",
        },
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    priority: None | int = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    run_now: None | bool = field(
        default=None,
        metadata={
            "name": "runNow",
            "type": "Attribute",
        },
    )
    state: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
        },
    )
    type_value: None | str = field(
        default=None,
        metadata={
            "name": "type",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class FavoriteListType:
    class Meta:
        name = "favoriteListType"

    favorite: list[FavoriteType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class LinkedTaskStepType:
    class Meta:
        name = "linkedTaskStepType"

    task: None | TaskType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    step_number: None | int = field(
        default=None,
        metadata={
            "name": "stepNumber",
            "type": "Attribute",
        },
    )
    stop_downstream_tasks_on_failure: None | bool = field(
        default=None,
        metadata={
            "name": "stopDownstreamTasksOnFailure",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class TaskListType:
    class Meta:
        name = "taskListType"

    task: list[TaskType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class TsRequest:
    class Meta:
        name = "tsRequest"
        namespace = "http://tableau.com/api"

    actions: list[DataUpdateActionType] = field(
        default_factory=list,
        metadata={
            "type": "Element",
        },
    )
    action: None | UserActionType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    api_token: None | ApiTokenType = field(
        default=None,
        metadata={
            "name": "apiToken",
            "type": "Element",
        },
    )
    associated_user_luid_mapping: None | AssociatedUserLuidMappingType = field(
        default=None,
        metadata={
            "name": "associatedUserLuidMapping",
            "type": "Element",
        },
    )
    auth_federation_admin: None | AuthFederationConfigType = field(
        default=None,
        metadata={
            "name": "authFederationAdmin",
            "type": "Element",
        },
    )
    auth_federation_connector: None | AuthFederationConnectorType = field(
        default=None,
        metadata={
            "name": "authFederationConnector",
            "type": "Element",
        },
    )
    auth_federation_connectors: None | AuthFederationConnectorListType = field(
        default=None,
        metadata={
            "name": "authFederationConnectors",
            "type": "Element",
        },
    )
    auth_federation_key: None | AuthFederationKeyType = field(
        default=None,
        metadata={
            "name": "authFederationKey",
            "type": "Element",
        },
    )
    bridge_client: None | BridgeClientType = field(
        default=None,
        metadata={
            "name": "bridgeClient",
            "type": "Element",
        },
    )
    bridge_client_move_request: None | BridgeClientMoveRequestType = field(
        default=None,
        metadata={
            "name": "bridgeClientMoveRequest",
            "type": "Element",
        },
    )
    bridge_domain: None | EdgePoolDomainRequestType = field(
        default=None,
        metadata={
            "name": "bridgeDomain",
            "type": "Element",
        },
    )
    broadcast_view_send: None | BroadcastViewSendType = field(
        default=None,
        metadata={
            "name": "broadcastViewSend",
            "type": "Element",
        },
    )
    connected_application: None | ConnectedApplicationType = field(
        default=None,
        metadata={
            "name": "connectedApplication",
            "type": "Element",
        },
    )
    connected_applications: None | ConnectedApplicationListType = field(
        default=None,
        metadata={
            "name": "connectedApplications",
            "type": "Element",
        },
    )
    column: None | ColumnType = field(
        default=None,
        metadata={"type": "Element"},
    )
    connection: None | ConnectionType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    connection_luids: None | ConnectionLuidListType = field(
        default=None,
        metadata={
            "name": "connectionLuids",
            "type": "Element",
        },
    )
    connections: None | ConnectionListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    connector: None | ConnectorType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    connectors: None | ConnectorListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    content_list: None | ContentListType = field(
        default=None,
        metadata={
            "name": "contentList",
            "type": "Element",
        },
    )
    create_server_scim_config_request: (
        None | CreateServerScimConfigRequestType
    ) = field(
        default=None,
        metadata={
            "name": "createServerScimConfigRequest",
            "type": "Element",
        },
    )
    create_server_scim_config_request_for_update: (
        None | CreateServerScimConfigRequestUpdateType
    ) = field(
        default=None,
        metadata={
            "name": "createServerScimConfigRequestForUpdate",
            "type": "Element",
        },
    )
    credentials: None | TableauCredentialsType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    custom_view: None | CustomViewType = field(
        default=None,
        metadata={
            "name": "customView",
            "type": "Element",
        },
    )
    data_alert: None | DataAlertType = field(
        default=None,
        metadata={
            "name": "dataAlert",
            "type": "Element",
        },
    )
    data_alert_create_alert: None | DataAlertCreateAlertType = field(
        default=None,
        metadata={
            "name": "dataAlertCreateAlert",
            "type": "Element",
        },
    )
    data_alerts: None | DataAlertListType = field(
        default=None,
        metadata={
            "name": "dataAlerts",
            "type": "Element",
        },
    )
    data_quality_indicator: None | DataQualityIndicatorType = field(
        default=None,
        metadata={
            "name": "dataQualityIndicator",
            "type": "Element",
        },
    )
    data_quality_trigger: None | DataQualityTriggerType = field(
        default=None,
        metadata={
            "name": "dataQualityTrigger",
            "type": "Element",
        },
    )
    data_quality_warning: None | DataQualityWarningType = field(
        default=None,
        metadata={
            "name": "dataQualityWarning",
            "type": "Element",
        },
    )
    database: None | DatabaseType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    database_anchor: None | DatabaseAnchorRequestType = field(
        default=None,
        metadata={
            "name": "databaseAnchor",
            "type": "Element",
        },
    )
    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    datasources: None | DataSourceListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    destination_server_url: None | str = field(
        default=None,
        metadata={
            "name": "destinationServerUrl",
            "type": "Element",
        },
    )
    destination_site_luid: None | str = field(
        default=None,
        metadata={
            "name": "destinationSiteLuid",
            "type": "Element",
        },
    )
    destination_site_url_namespace: None | str = field(
        default=None,
        metadata={
            "name": "destinationSiteUrlNamespace",
            "type": "Element",
        },
    )
    domain: None | DomainDirectiveType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    edge_pool: None | EdgePoolRequestType = field(
        default=None,
        metadata={
            "name": "edgePool",
            "type": "Element",
        },
    )
    encrypted_keychain_list: None | EncryptedKeychainListType = field(
        default=None,
        metadata={
            "name": "encryptedKeychainList",
            "type": "Element",
        },
    )
    execution_context: None | LinkUserExecutionContextType = field(
        default=None,
        metadata={
            "name": "executionContext",
            "type": "Element",
        },
    )
    extensions_server_settings: None | ExtensionsServerSettingsType = field(
        default=None,
        metadata={
            "name": "extensionsServerSettings",
            "type": "Element",
        },
    )
    extensions_site_settings: None | ExtensionsSiteSettingsType = field(
        default=None,
        metadata={
            "name": "extensionsSiteSettings",
            "type": "Element",
        },
    )
    external_authorization_server: None | ExternalAuthorizationServerType = (
        field(
            default=None,
            metadata={
                "name": "externalAuthorizationServer",
                "type": "Element",
            },
        )
    )
    external_authorization_server_list: (
        None | ExternalAuthorizationServerListType
    ) = field(
        default=None,
        metadata={
            "name": "externalAuthorizationServerList",
            "type": "Element",
        },
    )
    extract_refresh: None | TaskExtractRefreshType = field(
        default=None,
        metadata={
            "name": "extractRefresh",
            "type": "Element",
        },
    )
    favorite: None | FavoriteType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    favorite_orderings: None | FavoriteOrderingListType = field(
        default=None,
        metadata={
            "name": "favoriteOrderings",
            "type": "Element",
        },
    )
    flow: None | FlowType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    flow_run_spec: None | FlowRunSpecType = field(
        default=None,
        metadata={
            "name": "flowRunSpec",
            "type": "Element",
        },
    )
    group: None | GroupType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    group_set: None | GroupSetType = field(
        default=None,
        metadata={
            "name": "groupSet",
            "type": "Element",
        },
    )
    label: None | LabelType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    label_category: None | LabelCategoryType = field(
        default=None,
        metadata={
            "name": "labelCategory",
            "type": "Element",
        },
    )
    label_value: None | LabelValueType = field(
        default=None,
        metadata={
            "name": "labelValue",
            "type": "Element",
        },
    )
    link_site_migration: None | LinkSiteMigrationType = field(
        default=None,
        metadata={
            "name": "linkSiteMigration",
            "type": "Element",
        },
    )
    mcp_site_settings: None | McpSiteSettingsType = field(
        default=None,
        metadata={
            "name": "mcpSiteSettings",
            "type": "Element",
        },
    )
    metric: None | MetricType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    mobile_security_settings_list: None | MobileSecuritySettingsListType = (
        field(
            default=None,
            metadata={
                "name": "mobileSecuritySettingsList",
                "type": "Element",
            },
        )
    )
    payload: None | LinkUserPayloadType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    permissions: None | PermissionsType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    personal_access_token: None | PersonalAccessTokenType = field(
        default=None,
        metadata={
            "name": "personalAccessToken",
            "type": "Element",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    publish_to_salesforce: None | PublishToSalesforceRequestType = field(
        default=None,
        metadata={
            "name": "publishToSalesforce",
            "type": "Element",
        },
    )
    recommendation_dismissal: None | RecommendationDismissalType = field(
        default=None,
        metadata={
            "name": "recommendationDismissal",
            "type": "Element",
        },
    )
    resync_payload: None | ResyncTcmuserPayloadType = field(
        default=None,
        metadata={
            "name": "resyncPayload",
            "type": "Element",
        },
    )
    routing_rule: None | RoutingRuleRequestType = field(
        default=None,
        metadata={
            "name": "routingRule",
            "type": "Element",
        },
    )
    routing_rule_projects: None | RoutingRuleProjectsRequestType = field(
        default=None,
        metadata={
            "name": "routingRuleProjects",
            "type": "Element",
        },
    )
    schedule: None | ScheduleType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    schedule_luids: None | ScheduleLuidListType = field(
        default=None,
        metadata={
            "name": "scheduleLuids",
            "type": "Element",
        },
    )
    scim_configuration: None | ScimConfigurationType = field(
        default=None,
        metadata={
            "name": "scimConfiguration",
            "type": "Element",
        },
    )
    service_token: None | ServiceTokenType = field(
        default=None,
        metadata={
            "name": "serviceToken",
            "type": "Element",
        },
    )
    service_tokens: None | ServiceTokenListType = field(
        default=None,
        metadata={
            "name": "serviceTokens",
            "type": "Element",
        },
    )
    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    site_oidcconfiguration: None | SiteOidcconfigurationType = field(
        default=None,
        metadata={
            "name": "siteOIDCConfiguration",
            "type": "Element",
        },
    )
    sites: None | SiteListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    subscription: None | SubscriptionType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    suggestion_feedback: None | SuggestionFeedbackType = field(
        default=None,
        metadata={
            "name": "suggestionFeedback",
            "type": "Element",
        },
    )
    table: None | TableType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    tag_batch: None | TagBatchType = field(
        default=None,
        metadata={
            "name": "tagBatch",
            "type": "Element",
        },
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    tas_site_oauth_client: None | TasSiteOauthClientType = field(
        default=None,
        metadata={
            "name": "tasSiteOAuthClient",
            "type": "Element",
        },
    )
    tas_site_oauth_clients: None | TasSiteOauthClientListType = field(
        default=None,
        metadata={
            "name": "tasSiteOAuthClients",
            "type": "Element",
        },
    )
    task: None | TaskType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    user: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    user_notifications_preference: None | UserNotificationsPreferenceType = (
        field(
            default=None,
            metadata={
                "name": "userNotificationsPreference",
                "type": "Element",
            },
        )
    )
    user_notifications_preferences: (
        None | UserNotificationsPreferenceListType
    ) = field(
        default=None,
        metadata={
            "name": "userNotificationsPreferences",
            "type": "Element",
        },
    )
    users: None | UserListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    virtual_connection: None | VirtualConnectionType = field(
        default=None,
        metadata={
            "name": "virtualConnection",
            "type": "Element",
        },
    )
    virtual_connection_connections: None | VirtualConnectionConnectionsType = (
        field(
            default=None,
            metadata={
                "name": "virtualConnectionConnections",
                "type": "Element",
            },
        )
    )
    virtual_connection_source_connection: (
        None | VirtualConnectionSourceConnectionType
    ) = field(
        default=None,
        metadata={
            "name": "virtualConnectionSourceConnection",
            "type": "Element",
        },
    )
    virtual_connections: None | VirtualConnectionListType = field(
        default=None,
        metadata={
            "name": "virtualConnections",
            "type": "Element",
        },
    )
    webhook: None | WebhookType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )


@dataclass(kw_only=True)
class LinkedTaskStepListType:
    class Meta:
        name = "linkedTaskStepListType"

    linked_task_steps: list[LinkedTaskStepType] = field(
        default_factory=list,
        metadata={
            "name": "linkedTaskSteps",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class LinkedTaskType:
    class Meta:
        name = "linkedTaskType"

    schedule: None | ScheduleType = field(
        default=None,
        metadata={
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )
    linked_task_steps: None | LinkedTaskStepListType = field(
        default=None,
        metadata={
            "name": "linkedTaskSteps",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        }
    )
    id: None | str = field(
        default=None,
        metadata={
            "type": "Attribute",
            "pattern": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        },
    )
    num_steps: None | int = field(
        default=None,
        metadata={
            "name": "numSteps",
            "type": "Attribute",
        },
    )


@dataclass(kw_only=True)
class LinkedTaskListType:
    class Meta:
        name = "linkedTaskListType"

    linked_tasks: list[LinkedTaskType] = field(
        default_factory=list,
        metadata={
            "name": "linkedTasks",
            "type": "Element",
            "namespace": "http://tableau.com/api",
        },
    )


@dataclass(kw_only=True)
class TsResponse:
    class Meta:
        name = "tsResponse"
        namespace = "http://tableau.com/api"

    databases: None | DatabaseListType = field(
        default=None,
        metadata={"type": "Element"},
    )
    tables: None | TableListType = field(
        default=None,
        metadata={"type": "Element"},
    )
    columns: None | ColumnListType = field(
        default=None,
        metadata={"type": "Element"},
    )
    column: None | ColumnType = field(
        default=None,
        metadata={"type": "Element"},
    )
    pagination: None | PaginationType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    custom_views: None | CustomViewListType = field(
        default=None,
        metadata={
            "name": "customViews",
            "type": "Element",
        },
    )
    datasources: None | DataSourceListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    extracts: None | ExtractListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    flow_output_steps: None | FlowOutputStepListType = field(
        default=None,
        metadata={
            "name": "flowOutputSteps",
            "type": "Element",
        },
    )
    flow_runs: None | FlowRunListType = field(
        default=None,
        metadata={
            "name": "flowRuns",
            "type": "Element",
        },
    )
    flows: None | FlowListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    group_sets: None | GroupSetListType = field(
        default=None,
        metadata={
            "name": "groupSets",
            "type": "Element",
        },
    )
    groups: None | GroupListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    linked_tasks: None | LinkedTaskListType = field(
        default=None,
        metadata={
            "name": "linkedTasks",
            "type": "Element",
        },
    )
    metrics: None | MetricListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    projects: None | ProjectListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    revisions: None | RevisionListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    schedules: None | ScheduleListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    sites: None | SiteListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    subscriptions: None | SubscriptionListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    users: None | UserListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    workbooks: None | WorkbookListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    action: None | UserActionType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    actions: None | OnboardingActionsType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    api_token: None | ApiTokenType = field(
        default=None,
        metadata={
            "name": "apiToken",
            "type": "Element",
        },
    )
    associated_user_luid_list: None | AssociatedUserLuidListType = field(
        default=None,
        metadata={
            "name": "associatedUserLuidList",
            "type": "Element",
        },
    )
    auth_federation_admin: None | AuthFederationConfigType = field(
        default=None,
        metadata={
            "name": "authFederationAdmin",
            "type": "Element",
        },
    )
    auth_federation_connector: None | AuthFederationConnectorType = field(
        default=None,
        metadata={
            "name": "authFederationConnector",
            "type": "Element",
        },
    )
    auth_federation_connectors: None | AuthFederationConnectorListType = field(
        default=None,
        metadata={
            "name": "authFederationConnectors",
            "type": "Element",
        },
    )
    auth_federation_key: None | AuthFederationKeyType = field(
        default=None,
        metadata={
            "name": "authFederationKey",
            "type": "Element",
        },
    )
    background_job: None | BackgroundJobType = field(
        default=None,
        metadata={
            "name": "backgroundJob",
            "type": "Element",
        },
    )
    background_jobs: None | BackgroundJobListType = field(
        default=None,
        metadata={
            "name": "backgroundJobs",
            "type": "Element",
        },
    )
    bridge_client: None | BridgeClientType = field(
        default=None,
        metadata={
            "name": "bridgeClient",
            "type": "Element",
        },
    )
    bridge_clients: None | BridgeClientListType = field(
        default=None,
        metadata={
            "name": "bridgeClients",
            "type": "Element",
        },
    )
    bridge_domain: None | EdgePoolDomainTypeList = field(
        default=None,
        metadata={
            "name": "bridgeDomain",
            "type": "Element",
        },
    )
    broadcast_view: None | BroadcastViewType = field(
        default=None,
        metadata={
            "name": "broadcastView",
            "type": "Element",
        },
    )
    broadcast_views: None | BroadcastViewListType = field(
        default=None,
        metadata={
            "name": "broadcastViews",
            "type": "Element",
        },
    )
    connected_application: None | ConnectedApplicationType = field(
        default=None,
        metadata={
            "name": "connectedApplication",
            "type": "Element",
        },
    )
    connected_application_secret: None | ConnectedApplicationSecretType = (
        field(
            default=None,
            metadata={
                "name": "connectedApplicationSecret",
                "type": "Element",
            },
        )
    )
    connected_applications: None | ConnectedApplicationListType = field(
        default=None,
        metadata={
            "name": "connectedApplications",
            "type": "Element",
        },
    )
    connection: None | ConnectionType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    connections: None | ConnectionListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    connectors: None | ConnectorListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    content_item: None | ContentItemType = field(
        default=None,
        metadata={
            "name": "contentItem",
            "type": "Element",
        },
    )
    content_items: None | ContentItemListType = field(
        default=None,
        metadata={
            "name": "contentItems",
            "type": "Element",
        },
    )
    content_location: None | LocationType = field(
        default=None,
        metadata={
            "name": "contentLocation",
            "type": "Element",
        },
    )
    create_server_scim_config_response: (
        None | CreateServerScimConfigResponseType
    ) = field(
        default=None,
        metadata={
            "name": "createServerScimConfigResponse",
            "type": "Element",
        },
    )
    create_server_scim_config_response_for_update: (
        None | CreateServerScimConfigResponseUpdateType
    ) = field(
        default=None,
        metadata={
            "name": "createServerScimConfigResponseForUpdate",
            "type": "Element",
        },
    )
    credentials: None | TableauCredentialsType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    custom_view: None | CustomViewType = field(
        default=None,
        metadata={
            "name": "customView",
            "type": "Element",
        },
    )
    custom_view_as_user_default_results: (
        None | CustomViewAsUserDefaultViewResultListType
    ) = field(
        default=None,
        metadata={
            "name": "customViewAsUserDefaultResults",
            "type": "Element",
        },
    )
    data_alert: None | DataAlertType = field(
        default=None,
        metadata={
            "name": "dataAlert",
            "type": "Element",
        },
    )
    data_alert_create_alert: None | DataAlertCreateAlertType = field(
        default=None,
        metadata={
            "name": "dataAlertCreateAlert",
            "type": "Element",
        },
    )
    data_alert_update_results: None | DataAlertUpdateStatusListType = field(
        default=None,
        metadata={
            "name": "dataAlertUpdateResults",
            "type": "Element",
        },
    )
    data_alerts: None | DataAlertListType = field(
        default=None,
        metadata={
            "name": "dataAlerts",
            "type": "Element",
        },
    )
    data_alerts_recipient: None | DataAlertsRecipientType = field(
        default=None,
        metadata={
            "name": "dataAlertsRecipient",
            "type": "Element",
        },
    )
    data_alerts_recipient_list: None | DataAlertsRecipientListType = field(
        default=None,
        metadata={
            "name": "dataAlertsRecipientList",
            "type": "Element",
        },
    )
    data_quality_indicator: None | DataQualityIndicatorType = field(
        default=None,
        metadata={
            "name": "dataQualityIndicator",
            "type": "Element",
        },
    )
    data_quality_indicator_list: None | DataQualityIndicatorListType = field(
        default=None,
        metadata={
            "name": "dataQualityIndicatorList",
            "type": "Element",
        },
    )
    data_quality_trigger: None | DataQualityTriggerType = field(
        default=None,
        metadata={
            "name": "dataQualityTrigger",
            "type": "Element",
        },
    )
    data_quality_trigger_list: None | DataQualityTriggerListType = field(
        default=None,
        metadata={
            "name": "dataQualityTriggerList",
            "type": "Element",
        },
    )
    data_quality_warning: None | DataQualityWarningType = field(
        default=None,
        metadata={
            "name": "dataQualityWarning",
            "type": "Element",
        },
    )
    data_quality_warning_list: None | DataQualityWarningListType = field(
        default=None,
        metadata={
            "name": "dataQualityWarningList",
            "type": "Element",
        },
    )
    database: None | DatabaseType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    database_anchors: None | DatabaseAnchorResponseListType = field(
        default=None,
        metadata={
            "name": "databaseAnchors",
            "type": "Element",
        },
    )
    datasource: None | DataSourceType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    domain: None | DomainDirectiveType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    domain_list: None | DomainDirectiveListType = field(
        default=None,
        metadata={
            "name": "domainList",
            "type": "Element",
        },
    )
    downgrade_info: None | DegradationListType = field(
        default=None,
        metadata={
            "name": "downgradeInfo",
            "type": "Element",
        },
    )
    edge_pool: None | EdgePoolResponseTypeList = field(
        default=None,
        metadata={
            "name": "edgePool",
            "type": "Element",
        },
    )
    encrypted_keychain_list: None | EncryptedKeychainListType = field(
        default=None,
        metadata={
            "name": "encryptedKeychainList",
            "type": "Element",
        },
    )
    error: None | ErrorType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    extension_url_status: None | ExtensionUrlStatusType = field(
        default=None,
        metadata={
            "name": "extensionUrlStatus",
            "type": "Element",
        },
    )
    extensions_server_settings: None | ExtensionsServerSettingsType = field(
        default=None,
        metadata={
            "name": "extensionsServerSettings",
            "type": "Element",
        },
    )
    extensions_site_settings: None | ExtensionsSiteSettingsType = field(
        default=None,
        metadata={
            "name": "extensionsSiteSettings",
            "type": "Element",
        },
    )
    external_authorization_server: None | ExternalAuthorizationServerType = (
        field(
            default=None,
            metadata={
                "name": "externalAuthorizationServer",
                "type": "Element",
            },
        )
    )
    external_authorization_server_list: (
        None | ExternalAuthorizationServerListType
    ) = field(
        default=None,
        metadata={
            "name": "externalAuthorizationServerList",
            "type": "Element",
        },
    )
    extract_refresh: None | TaskExtractRefreshType = field(
        default=None,
        metadata={
            "name": "extractRefresh",
            "type": "Element",
        },
    )
    favorites: None | FavoriteListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    file_upload: None | FileUploadType = field(
        default=None,
        metadata={
            "name": "fileUpload",
            "type": "Element",
        },
    )
    flow: None | FlowType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    flow_run: None | FlowRunType = field(
        default=None,
        metadata={
            "name": "flowRun",
            "type": "Element",
        },
    )
    flow_warnings: None | FlowWarningsListContainerType = field(
        default=None,
        metadata={
            "name": "flowWarnings",
            "type": "Element",
        },
    )
    generative_ai_check_registration: None | StatusType = field(
        default=None,
        metadata={
            "name": "generativeAiCheckRegistration",
            "type": "Element",
        },
    )
    generative_ai_registration: None | GenerativeAiRegistrationType = field(
        default=None,
        metadata={
            "name": "generativeAiRegistration",
            "type": "Element",
        },
    )
    group: None | GroupType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    group_set: None | GroupSetType = field(
        default=None,
        metadata={
            "name": "groupSet",
            "type": "Element",
        },
    )
    job: None | JobType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    label: None | LabelType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    label_category: None | LabelCategoryType = field(
        default=None,
        metadata={
            "name": "labelCategory",
            "type": "Element",
        },
    )
    label_category_list: None | LabelCategoryListType = field(
        default=None,
        metadata={
            "name": "labelCategoryList",
            "type": "Element",
        },
    )
    label_list: None | LabelListType = field(
        default=None,
        metadata={
            "name": "labelList",
            "type": "Element",
        },
    )
    label_value: None | LabelValueType = field(
        default=None,
        metadata={
            "name": "labelValue",
            "type": "Element",
        },
    )
    label_value_list: None | LabelValueListType = field(
        default=None,
        metadata={
            "name": "labelValueList",
            "type": "Element",
        },
    )
    linked_task: None | LinkedTaskType = field(
        default=None,
        metadata={
            "name": "linkedTask",
            "type": "Element",
        },
    )
    linked_task_job: None | LinkedTaskJobType = field(
        default=None,
        metadata={
            "name": "linkedTaskJob",
            "type": "Element",
        },
    )
    mcp_site_settings: None | McpSiteSettingsType = field(
        default=None,
        metadata={
            "name": "mcpSiteSettings",
            "type": "Element",
        },
    )
    metric: None | MetricType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    mobile_security_settings_list: None | MobileSecuritySettingsListType = (
        field(
            default=None,
            metadata={
                "name": "mobileSecuritySettingsList",
                "type": "Element",
            },
        )
    )
    notification_preference_update_status: (
        None | NotificationPreferenceUpdateStatusType
    ) = field(
        default=None,
        metadata={
            "name": "notificationPreferenceUpdateStatus",
            "type": "Element",
        },
    )
    notification_update_result: (
        None | NotificationsPreferenceUpdateStatusListType
    ) = field(
        default=None,
        metadata={
            "name": "notificationUpdateResult",
            "type": "Element",
        },
    )
    onboarding: None | Onboarding = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    permissions: None | PermissionsType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    personal_access_token_validation: (
        None | PersonalAccessTokenValidationType
    ) = field(
        default=None,
        metadata={
            "name": "personalAccessTokenValidation",
            "type": "Element",
        },
    )
    personal_access_token_with_secret: (
        None | PersonalAccessTokenWithSecretType
    ) = field(
        default=None,
        metadata={
            "name": "personalAccessTokenWithSecret",
            "type": "Element",
        },
    )
    personal_access_tokens: None | PersonalAccessTokenListType = field(
        default=None,
        metadata={
            "name": "personalAccessTokens",
            "type": "Element",
        },
    )
    personal_space: None | PersonalSpaceType = field(
        default=None,
        metadata={
            "name": "personalSpace",
            "type": "Element",
        },
    )
    project: None | ProjectType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    publish_to_salesforce: None | PublishToSalesforceBatchType = field(
        default=None,
        metadata={
            "name": "publishToSalesforce",
            "type": "Element",
        },
    )
    recents: None | RecentListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    recommendations: None | RecommendationListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    routing_rule: None | RoutingRuleType = field(
        default=None,
        metadata={
            "name": "routingRule",
            "type": "Element",
        },
    )
    routing_rules: None | RoutingRuleListType = field(
        default=None,
        metadata={
            "name": "routingRules",
            "type": "Element",
        },
    )
    salesforce_apps: None | SalesforceAppListType = field(
        default=None,
        metadata={
            "name": "salesforceApps",
            "type": "Element",
        },
    )
    schedule: None | ScheduleType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    schedule_luids: None | ScheduleLuidListType = field(
        default=None,
        metadata={
            "name": "scheduleLuids",
            "type": "Element",
        },
    )
    scim_configuration: None | ScimConfigurationType = field(
        default=None,
        metadata={
            "name": "scimConfiguration",
            "type": "Element",
        },
    )
    scim_configurations: None | ScimConfigurationListType = field(
        default=None,
        metadata={
            "name": "scimConfigurations",
            "type": "Element",
        },
    )
    server_api_token: None | ServerApiTokenType = field(
        default=None,
        metadata={
            "name": "serverApiToken",
            "type": "Element",
        },
    )
    server_info: None | ServerInfo = field(
        default=None,
        metadata={
            "name": "serverInfo",
            "type": "Element",
        },
    )
    server_settings: None | ServerSettings = field(
        default=None,
        metadata={
            "name": "serverSettings",
            "type": "Element",
        },
    )
    service_token: None | ServiceTokenType = field(
        default=None,
        metadata={
            "name": "serviceToken",
            "type": "Element",
        },
    )
    service_tokens: None | ServiceTokenListType = field(
        default=None,
        metadata={
            "name": "serviceTokens",
            "type": "Element",
        },
    )
    session: None | SessionType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    sessions: None | SessionsType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    site: None | SiteType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    site_auth_configurations: None | SiteAuthConfigurationListType = field(
        default=None,
        metadata={
            "name": "siteAuthConfigurations",
            "type": "Element",
        },
    )
    site_encryption_metadata: None | SiteEncryptionMetadata = field(
        default=None,
        metadata={
            "name": "siteEncryptionMetadata",
            "type": "Element",
        },
    )
    site_oidcconfiguration: None | SiteOidcconfigurationType = field(
        default=None,
        metadata={
            "name": "siteOIDCConfiguration",
            "type": "Element",
        },
    )
    site_oidcconfigurations: None | SiteOidcconfigurationListType = field(
        default=None,
        metadata={
            "name": "siteOIDCConfigurations",
            "type": "Element",
        },
    )
    status: None | str = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    subscription: None | SubscriptionType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    suggestion: None | SuggestionType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    suggestion_list: None | SuggestionListType = field(
        default=None,
        metadata={
            "name": "suggestionList",
            "type": "Element",
        },
    )
    table: None | TableType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    tag_batch: None | TagBatchType = field(
        default=None,
        metadata={
            "name": "tagBatch",
            "type": "Element",
        },
    )
    tags: None | TagListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    tas_site_oauth_client: None | TasSiteOauthClientType = field(
        default=None,
        metadata={
            "name": "tasSiteOAuthClient",
            "type": "Element",
        },
    )
    tas_site_oauth_clients: None | TasSiteOauthClientListType = field(
        default=None,
        metadata={
            "name": "tasSiteOAuthClients",
            "type": "Element",
        },
    )
    task: None | TaskType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    tasks: None | TaskListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    uri: None | str = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    user: None | UserType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    user_notifications_preference: None | UserNotificationsPreferenceType = (
        field(
            default=None,
            metadata={
                "name": "userNotificationsPreference",
                "type": "Element",
            },
        )
    )
    user_notifications_preferences: (
        None | UserNotificationsPreferenceListType
    ) = field(
        default=None,
        metadata={
            "name": "userNotificationsPreferences",
            "type": "Element",
        },
    )
    user_operation_result: None | LinkUserOperationResultType = field(
        default=None,
        metadata={
            "name": "userOperationResult",
            "type": "Element",
        },
    )
    view: None | ViewType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    views: None | ViewListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    virtual_connection: None | VirtualConnectionType = field(
        default=None,
        metadata={
            "name": "virtualConnection",
            "type": "Element",
        },
    )
    virtual_connection_connections: None | VirtualConnectionConnectionsType = (
        field(
            default=None,
            metadata={
                "name": "virtualConnectionConnections",
                "type": "Element",
            },
        )
    )
    virtual_connection_source_connection: (
        None | VirtualConnectionSourceConnectionType
    ) = field(
        default=None,
        metadata={
            "name": "virtualConnectionSourceConnection",
            "type": "Element",
        },
    )
    virtual_connections: None | VirtualConnectionListType = field(
        default=None,
        metadata={
            "name": "virtualConnections",
            "type": "Element",
        },
    )
    webhook: None | WebhookType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    webhook_test_result: None | WebhookTestResultType = field(
        default=None,
        metadata={
            "name": "webhookTestResult",
            "type": "Element",
        },
    )
    webhooks: None | WebhookListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    workbook: None | WorkbookType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )
    warnings: None | WarningListType = field(
        default=None,
        metadata={
            "type": "Element",
        },
    )


@dataclass(kw_only=True)
class ColumnType:
    class Meta:
        name = "columnType"

    site: None | SiteType = field(
        default=None,
        metadata={"type": "Element", "namespace": "http://tableau.com/api"},
    )
    tags: None | TagListType = field(
        default=None,
        metadata={"type": "Element", "namespace": "http://tableau.com/api"},
    )
    id: None | str = field(default=None, metadata={"type": "Attribute"})
    name: None | str = field(default=None, metadata={"type": "Attribute"})
    description: None | str = field(default=None, metadata={"type": "Attribute"})
    nullable: None | bool = field(default=None, metadata={"type": "Attribute"})
    remote_type: None | str = field(default=None, metadata={"name": "remoteType", "type": "Attribute"})
    parent_table_id: None | str = field(default=None, metadata={"name": "parentTableId", "type": "Attribute"})


@dataclass(kw_only=True)
class DatabaseListType:
    class Meta:
        name = "databaseListType"

    database: list[DatabaseType] = field(
        default_factory=list,
        metadata={"type": "Element", "namespace": "http://tableau.com/api"},
    )


@dataclass(kw_only=True)
class TableListType:
    class Meta:
        name = "tableListType"

    table: list[TableType] = field(
        default_factory=list,
        metadata={"type": "Element", "namespace": "http://tableau.com/api"},
    )


@dataclass(kw_only=True)
class ColumnListType:
    class Meta:
        name = "columnListType"

    column: list[ColumnType] = field(
        default_factory=list,
        metadata={"type": "Element", "namespace": "http://tableau.com/api"},
    )
