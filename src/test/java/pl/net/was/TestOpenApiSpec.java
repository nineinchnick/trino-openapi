/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package pl.net.was;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Suppliers;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.parameters.Parameter;
import io.swagger.v3.parser.OpenAPIV3Parser;
import io.swagger.v3.parser.core.models.ParseOptions;
import io.swagger.v3.parser.core.models.SwaggerParseResult;
import io.trino.spi.TrinoException;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.SchemaNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.assertj.core.api.Assertions;
import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.connector.SchemaTableName.schemaTableName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;
import static pl.net.was.OpenApiErrorCode.OPENAPI_INVALID_SPEC;
import static pl.net.was.OpenApiSpec.ROW_ID;
import static pl.net.was.OpenApiSpec.SCHEMA_NAME;
import static pl.net.was.TestingOpenApiSpec.createSpec;

class TestOpenApiSpec
{
    // the spec is big, so it's loaded once for all tests
    private static final Supplier<OpenApiSpec> DATADOG_SPEC = Suppliers.memoize(() -> createSpec(new OpenApiConfig().setSpecLocation("specs/datadog.yaml")));

    private final Schema<?> intSchema = newSchema("integer");
    private final Schema<?> numberSchema = newSchema("number");
    private final Schema<?> stringSchema = newSchema("string");
    private final Schema<?> booleanSchema = newSchema("boolean");
    private final Schema<?> arraySchema = newSchema("array");
    private final Schema<?> objectSchema = newSchema("object");
    private final Schema<?> nullSchema = new Schema<>();

    private static Schema<?> newSchema(String type)
    {
        Schema<?> schema = new Schema<>();
        schema.setType(type);
        return schema;
    }

    @Test
    public void getGithubTables()
    {
        OpenApiSpec spec = loadSpec("github.json");
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        Set<String> expected = Set.of(
                "repos_contributors",
                "repos_pages",
                "orgs_projects_v2");
        Assertions.assertThat(tables.keySet()).containsAll(expected);
    }

    @Test
    public void getGithubUnionTables()
    {
        OpenApiSpec spec = loadSpec("github.json");
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        // GET /repos/{owner}/{repo}/contents/{path} returns a file, a symlink, a submodule, or an array of directory entries,
        // and the content of PUT responses is a different type than the file content
        RowType linksType = RowType.from(List.of(
                RowType.field("git", VARCHAR),
                RowType.field("html", VARCHAR),
                RowType.field("self", VARCHAR)));
        Assertions.assertThat(tables.get("repos_contents"))
                // the commit is only included in responses of writes
                .filteredOn(column -> column.getRequiresPredicate().isEmpty() && column.getOptionalPredicate().isEmpty() && !column.getMetadata().isHidden() && !column.getName().equals("commit"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("type", VARCHAR, true),
                        Assertions.tuple("size", BIGINT, true),
                        Assertions.tuple("name", VARCHAR, true),
                        Assertions.tuple("content", VARCHAR, true),
                        Assertions.tuple("content_2", RowType.from(List.of(
                                RowType.field("name", VARCHAR),
                                RowType.field("path", VARCHAR),
                                RowType.field("sha", VARCHAR),
                                RowType.field("size", BIGINT),
                                RowType.field("url", VARCHAR),
                                RowType.field("html_url", VARCHAR),
                                RowType.field("git_url", VARCHAR),
                                RowType.field("download_url", VARCHAR),
                                RowType.field("type", VARCHAR),
                                RowType.field("_links", RowType.from(List.of(
                                        RowType.field("self", VARCHAR),
                                        RowType.field("git", VARCHAR),
                                        RowType.field("html", VARCHAR)))))), true),
                        Assertions.tuple("url", VARCHAR, true),
                        Assertions.tuple("git_url", VARCHAR, true),
                        Assertions.tuple("html_url", VARCHAR, true),
                        Assertions.tuple("download_url", VARCHAR, true),
                        Assertions.tuple("_links", linksType, true),
                        Assertions.tuple("encoding", VARCHAR, true),
                        Assertions.tuple("target", VARCHAR, true),
                        Assertions.tuple("submodule_git_url", VARCHAR, true));

        // GET /user returns either a private or a public user, so all of their fields are nullable
        Assertions.assertThat(tables.get("user"))
                .filteredOn(column -> column.getOptionalPredicate().isEmpty())
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                .contains(
                        Assertions.tuple("login", VARCHAR, true),
                        Assertions.tuple("id", BIGINT, true),
                        Assertions.tuple("public_repos", BIGINT, true),
                        Assertions.tuple("private_gists", BIGINT, true),
                        Assertions.tuple("two_factor_authentication", BOOLEAN, true),
                        Assertions.tuple("plan", RowType.from(List.of(
                                RowType.field("collaborators", BIGINT),
                                RowType.field("name", VARCHAR),
                                RowType.field("space", BIGINT),
                                RowType.field("private_repos", BIGINT))), true),
                        Assertions.tuple("ldap_dn", VARCHAR, true));

        // timeline events are a oneOf of many event types, which define actors with different fields, so they're merged into a single row
        Assertions.assertThat(tables.get("repos_issues_timeline"))
                .filteredOn(column -> column.getName().equals("actor"))
                .singleElement()
                .extracting(OpenApiColumn::getType)
                .isInstanceOf(RowType.class);
    }

    @Test
    public void getGithubExtensionTables()
    {
        OpenApiSpec spec = loadSpecFile("specs/github.json");
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        Set<String> expected = Set.of(
                "orgs",
                "repos",
                "repos_actions_workflows");
        Assertions.assertThat(tables.keySet()).containsAll(expected);

        OpenApiTableHandle orgsTableHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "orgs"));
        String paramsPath = "/orgs/{org}";
        Assertions.assertThat(orgsTableHandle.getSelectPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.GET, "/orgs/{org}"));
        Assertions.assertThat(orgsTableHandle.getInsertPaths()).isEmpty();
        Assertions.assertThat(orgsTableHandle.getUpdatePaths()).containsExactly(new HttpPath(PathItem.HttpMethod.PATCH, "/orgs/{org}"));
        Assertions.assertThat(orgsTableHandle.getDeletePaths()).containsExactly(new HttpPath(PathItem.HttpMethod.DELETE, "/orgs/{org}"));
        List<OpenApiColumn> orgColumns = tables.get("orgs").stream()
                .map(column -> {
                    // compare only source types, so rebuild it without any other attribute
                    Schema<?> sourceType = new Schema<>();
                    sourceType.setType(column.getSourceType().getType());
                    return OpenApiColumn.builderFrom(column)
                            .setSourceType(sourceType)
                            // checked in testResponseRequiredPaths
                            .setResponseRequiredPaths(Set.of())
                            .build();
                })
                .toList();
        Assertions.assertThat(orgColumns)
                .containsExactly(
                        OpenApiColumn.builder()
                                .setName("__trino_row_id")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setIsHidden(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("login").setSourceName("login")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("id").setSourceName("id")
                                .setType(BIGINT).setSourceType(intSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("node_id").setSourceName("node_id")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("url").setSourceName("url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("repos_url").setSourceName("repos_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("events_url").setSourceName("events_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("hooks_url").setSourceName("hooks_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("issues_url").setSourceName("issues_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_url").setSourceName("members_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("public_members_url").setSourceName("public_members_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("avatar_url").setSourceName("avatar_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("description").setSourceName("description")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("name").setSourceName("name")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("company").setSourceName("company")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("blog").setSourceName("blog")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("location").setSourceName("location")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("email").setSourceName("email")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("twitter_username").setSourceName("twitter_username")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("is_verified").setSourceName("is_verified")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("has_organization_projects").setSourceName("has_organization_projects")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("has_repository_projects").setSourceName("has_repository_projects")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("public_repos").setSourceName("public_repos")
                                .setType(BIGINT).setSourceType(intSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("public_gists").setSourceName("public_gists")
                                .setType(BIGINT).setSourceType(intSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("followers").setSourceName("followers")
                                .setType(BIGINT).setSourceType(intSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("following").setSourceName("following")
                                .setType(BIGINT).setSourceType(intSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("html_url").setSourceName("html_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("type").setSourceName("type")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("total_private_repos").setSourceName("total_private_repos")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("owned_private_repos").setSourceName("owned_private_repos")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("private_gists").setSourceName("private_gists")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("disk_usage").setSourceName("disk_usage")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("collaborators").setSourceName("collaborators")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        The number of collaborators on private repositories.

                                        This field may be null if the number of private repositories is over 50,000.""")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("billing_email").setSourceName("billing_email")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("plan").setSourceName("plan")
                                .setType(RowType.from(List.of(
                                        RowType.field("name", VARCHAR),
                                        RowType.field("space", BIGINT),
                                        RowType.field("private_repos", BIGINT),
                                        RowType.field("filled_seats", BIGINT),
                                        RowType.field("seats", BIGINT)))).setSourceType(objectSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("default_repository_permission").setSourceName("default_repository_permission")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("default_repository_branch").setSourceName("default_repository_branch")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setIsNullable(true)
                                .setComment("The default branch for repositories created in this organization.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_create_repositories").setSourceName("members_can_create_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("two_factor_requirement_enabled").setSourceName("two_factor_requirement_enabled")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_allowed_repository_creation_type").setSourceName("members_allowed_repository_creation_type")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_create_public_repositories").setSourceName("members_can_create_public_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_create_private_repositories").setSourceName("members_can_create_private_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_create_internal_repositories").setSourceName("members_can_create_internal_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_create_pages").setSourceName("members_can_create_pages")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_create_public_pages").setSourceName("members_can_create_public_pages")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_create_private_pages").setSourceName("members_can_create_private_pages")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_delete_repositories").setSourceName("members_can_delete_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_change_repo_visibility").setSourceName("members_can_change_repo_visibility")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_invite_outside_collaborators").setSourceName("members_can_invite_outside_collaborators")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_delete_issues").setSourceName("members_can_delete_issues")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("display_commenter_full_name_setting_enabled").setSourceName("display_commenter_full_name_setting_enabled")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("readers_can_create_discussions").setSourceName("readers_can_create_discussions")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_create_teams").setSourceName("members_can_create_teams")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_view_dependency_insights").setSourceName("members_can_view_dependency_insights")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("members_can_fork_private_repositories").setSourceName("members_can_fork_private_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("web_commit_signoff_required").setSourceName("web_commit_signoff_required")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("advanced_security_enabled_for_new_repositories").setSourceName("advanced_security_enabled_for_new_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        **Endpoint closing down notice.** Please use [code security configurations](https://docs.github.com/rest/code-security/configurations) instead.

                                        Whether GitHub Advanced Security is enabled for new repositories and repositories transferred to this organization.

                                        This field is only visible to organization owners or members of a team with the security manager role.""")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("dependabot_alerts_enabled_for_new_repositories").setSourceName("dependabot_alerts_enabled_for_new_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        **Endpoint closing down notice.** Please use [code security configurations](https://docs.github.com/rest/code-security/configurations) instead.

                                        Whether Dependabot alerts are automatically enabled for new repositories and repositories transferred to this organization.

                                        This field is only visible to organization owners or members of a team with the security manager role.""")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("dependabot_security_updates_enabled_for_new_repositories").setSourceName("dependabot_security_updates_enabled_for_new_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        **Endpoint closing down notice.** Please use [code security configurations](https://docs.github.com/rest/code-security/configurations) instead.

                                        Whether Dependabot security updates are automatically enabled for new repositories and repositories transferred to this organization.

                                        This field is only visible to organization owners or members of a team with the security manager role.""")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("dependency_graph_enabled_for_new_repositories").setSourceName("dependency_graph_enabled_for_new_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        **Endpoint closing down notice.** Please use [code security configurations](https://docs.github.com/rest/code-security/configurations) instead.

                                        Whether dependency graph is automatically enabled for new repositories and repositories transferred to this organization.

                                        This field is only visible to organization owners or members of a team with the security manager role.""")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("secret_scanning_enabled_for_new_repositories").setSourceName("secret_scanning_enabled_for_new_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        **Endpoint closing down notice.** Please use [code security configurations](https://docs.github.com/rest/code-security/configurations) instead.

                                        Whether secret scanning is automatically enabled for new repositories and repositories transferred to this organization.

                                        This field is only visible to organization owners or members of a team with the security manager role.""")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("secret_scanning_push_protection_enabled_for_new_repositories").setSourceName("secret_scanning_push_protection_enabled_for_new_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        **Endpoint closing down notice.** Please use [code security configurations](https://docs.github.com/rest/code-security/configurations) instead.

                                        Whether secret scanning push protection is automatically enabled for new repositories and repositories transferred to this organization.

                                        This field is only visible to organization owners or members of a team with the security manager role.""")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("secret_scanning_push_protection_custom_link_enabled").setSourceName("secret_scanning_push_protection_custom_link_enabled")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment("Whether a custom link is shown to contributors who are blocked from pushing a secret by push protection.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("secret_scanning_push_protection_custom_link").setSourceName("secret_scanning_push_protection_custom_link")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment("An optional URL string to display to contributors who are blocked from pushing a secret.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("created_at").setSourceName("created_at")
                                .setType(TIMESTAMP_MILLIS).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("updated_at").setSourceName("updated_at")
                                .setType(TIMESTAMP_MILLIS).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("archived_at").setSourceName("archived_at")
                                .setType(TIMESTAMP_MILLIS).setSourceType(stringSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("deploy_keys_enabled_for_repositories").setSourceName("deploy_keys_enabled_for_repositories")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment("Controls whether or not deploy keys may be added and used for repositories in the organization.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("org").setSourceName("org")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setRequiresPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.GET, paramsPath), ParameterLocation.PATH,
                                        new HttpPath(PathItem.HttpMethod.PATCH, paramsPath), ParameterLocation.PATH,
                                        new HttpPath(PathItem.HttpMethod.DELETE, paramsPath), ParameterLocation.PATH))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build());

        OpenApiTableHandle workflowTableHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "repos_actions_workflows"));
        String listPath = "/repos/{owner}/{repo}/actions/workflows";
        String onePath = "/repos/{owner}/{repo}/actions/workflows/{workflow_id}";
        Assertions.assertThat(workflowTableHandle.getSelectPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.GET, listPath), new HttpPath(PathItem.HttpMethod.GET, onePath));
        Assertions.assertThat(workflowTableHandle.getInsertPaths()).isEmpty();
        Assertions.assertThat(workflowTableHandle.getUpdatePaths()).isEmpty();
        Assertions.assertThat(workflowTableHandle.getDeletePaths()).isEmpty();
        List<OpenApiColumn> workflowColumns = tables.get("repos_actions_workflows").stream()
                .map(column -> {
                    // compare only source types, so rebuild it without any other attribute
                    Schema<?> sourceType = new Schema<>();
                    sourceType.setType(column.getSourceType().getType());
                    return OpenApiColumn.builderFrom(column)
                            .setSourceType(sourceType)
                            // checked in testResponseRequiredPaths
                            .setResponseRequiredPaths(Set.of())
                            .build();
                })
                .toList();
        Assertions.assertThat(workflowColumns)
                .containsExactly(
                        OpenApiColumn.builder()
                                .setName("total_count").setSourceName("total_count")
                                .setType(BIGINT).setSourceType(intSchema)
                                // only returned when listing workflows
                                .setIsNullable(true)
                                .setIsHidden(true)
                                .setEnvelopePaths(Set.of(new HttpPath(PathItem.HttpMethod.GET, listPath)))
                                .build(),
                        OpenApiColumn.builder()
                                .setName("id").setSourceName("id")
                                .setType(BIGINT).setSourceType(intSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("node_id").setSourceName("node_id")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("name").setSourceName("name")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("path").setSourceName("path")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("state").setSourceName("state")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("created_at").setSourceName("created_at")
                                .setType(TIMESTAMP_MILLIS).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("updated_at").setSourceName("updated_at")
                                .setType(TIMESTAMP_MILLIS).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("url").setSourceName("url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("html_url").setSourceName("html_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("badge_url").setSourceName("badge_url")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("deleted_at").setSourceName("deleted_at")
                                .setType(TIMESTAMP_MILLIS).setSourceType(stringSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("owner").setSourceName("owner")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setRequiresPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.PATH,
                                        new HttpPath(PathItem.HttpMethod.GET, onePath), ParameterLocation.PATH))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("repo").setSourceName("repo")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setRequiresPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.PATH,
                                        new HttpPath(PathItem.HttpMethod.GET, onePath), ParameterLocation.PATH))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("per_page").setSourceName("per_page")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setParameterDefaults(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), 100L))
                                .setIsNullable(true)
                                .setIsHidden(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("page").setSourceName("page")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsHidden(true)
                                .setIsPageNumber(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("workflow_id").setSourceName("workflow_id")
                                .setType(VARCHAR).setSourceType(nullSchema)
                                .setRequiresPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, onePath), ParameterLocation.PATH))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build());
    }

    @Test
    public void getGithubPaginatedTables()
    {
        OpenApiSpec spec = loadSpecFile("specs/github.json");

        // the pagination extensions come from dev/specs/github.patch.json, so check that they match the upstream operations:
        // the page parameters must exist, and rows must be read from an array, either the whole response or the results path

        record PaginatedPath(String table, String path, String resultColumn) {}

        List<PaginatedPath> paginatedPaths = List.of(
                new PaginatedPath("orgs_members", "/orgs/{org}/members", "login"),
                new PaginatedPath("repos_actions_runs", "/repos/{owner}/{repo}/actions/runs", "head_branch"),
                new PaginatedPath("repos_actions_runs_jobs", "/repos/{owner}/{repo}/actions/runs/{run_id}/jobs", "steps"),
                new PaginatedPath("repos_actions_workflows", "/repos/{owner}/{repo}/actions/workflows", "badge_url"),
                new PaginatedPath("repos_actions_workflows_runs", "/repos/{owner}/{repo}/actions/workflows/{workflow_id}/runs", "head_branch"),
                new PaginatedPath("repos_owner_repo_issues_comments_comment_id", "/repos/{owner}/{repo}/issues/comments", "body"),
                new PaginatedPath("user_repos", "/user/repos", "full_name"),
                new PaginatedPath("orgs_repos", "/orgs/{org}/repos", "full_name"),
                new PaginatedPath("repos_branches", "/repos/{owner}/{repo}/branches", "protected"),
                new PaginatedPath("repos_contributors", "/repos/{owner}/{repo}/contributors", "contributions"),
                new PaginatedPath("repos_issues", "/repos/{owner}/{repo}/issues", "title"),
                new PaginatedPath("repos_pulls", "/repos/{owner}/{repo}/pulls", "title"),
                new PaginatedPath("repos_releases", "/repos/{owner}/{repo}/releases", "tag_name"),
                new PaginatedPath("repos_tags", "/repos/{owner}/{repo}/tags", "zipball_url"),
                new PaginatedPath("users_repos", "/users/{username}/repos", "full_name"));
        for (PaginatedPath paginatedPath : paginatedPaths) {
            HttpPath httpPath = new HttpPath(PathItem.HttpMethod.GET, paginatedPath.path());
            Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, paginatedPath.table())).get(httpPath))
                    .as("pagination of %s", paginatedPath.path())
                    .isNotNull()
                    .extracting(Pagination::limitParam)
                    .isEqualTo(Optional.of("per_page"));
            List<OpenApiColumn> columns = spec.getTables().get(paginatedPath.table());
            Assertions.assertThat(columns)
                    .as("page number of %s", paginatedPath.path())
                    .filteredOn(OpenApiColumn::isPageNumber)
                    .singleElement()
                    .satisfies(column -> Assertions.assertThat(column.getOptionalPredicate()).containsEntry(httpPath, ParameterLocation.QUERY));
            Assertions.assertThat(columns)
                    .as("columns of %s", paginatedPath.path())
                    .extracting(OpenApiColumn::getName)
                    .contains(paginatedPath.resultColumn(), "per_page");
        }
    }

    @Test
    public void getGithubPatchedOperations()
            throws IOException
    {
        OpenApiSpec spec = loadSpecFile("specs/github.json");
        Map<HttpPath, String> selectTables = spec.getTables().keySet().stream()
                .flatMap(table -> spec.getTableHandle(schemaTableName(SCHEMA_NAME, table)).getSelectPaths().stream()
                        .map(path -> Map.entry(path, table)))
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue, (first, _) -> first));

        // GitHub sends the reset time in every response, so only the remaining requests tell an exceeded rate limit from missing permissions
        Assertions.assertThat(spec.getRateLimitHeaders())
                .contains(new RateLimitHeaders("x-ratelimit-reset", RateLimitHeaders.ResetFormat.EPOCH_SECONDS, Optional.of("x-ratelimit-remaining")));
        // error responses have a message, and operations without the extension use the one of the document
        Assertions.assertThat(spec.getErrorPointers(schemaTableName(SCHEMA_NAME, "repos_commits")))
                .containsEntry(new HttpPath(PathItem.HttpMethod.GET, "/repos/{owner}/{repo}/commits/{ref}"), JsonPointer.compile("/message"))
                .containsEntry(new HttpPath(PathItem.HttpMethod.GET, "/repos/{owner}/{repo}/commits"), JsonPointer.compile("/message"));

        // nothing else checks that every operation in the patch still matches the upstream spec
        JsonNode patchPaths = new ObjectMapper().readTree(Path.of("dev/specs/github.patch.json").toFile()).get("paths");
        Assertions.assertThat(patchPaths.properties()).isNotEmpty();
        for (Map.Entry<String, JsonNode> patchPath : patchPaths.properties()) {
            HttpPath httpPath = new HttpPath(PathItem.HttpMethod.GET, patchPath.getKey());
            JsonNode extension = patchPath.getValue().get("get").get("x-trino");
            String table = selectTables.get(httpPath);
            Assertions.assertThat(table).as("table selecting %s", httpPath).isNotNull();
            List<OpenApiColumn> columns = spec.getTables().get(table);
            if (extension.has("pageParam")) {
                Assertions.assertThat(columns)
                        .as("page number of %s", httpPath)
                        .filteredOn(OpenApiColumn::isPageNumber)
                        .anySatisfy(column -> Assertions.assertThat(column.getOptionalPredicate()).containsEntry(httpPath, ParameterLocation.QUERY));
                Assertions.assertThat(columns)
                        .as("page size of %s", httpPath)
                        .anySatisfy(column -> {
                            Assertions.assertThat(column.getSourceName()).isEqualTo(extension.get("limitParam").asText());
                            Assertions.assertThat(column.getOptionalPredicate()).containsEntry(httpPath, ParameterLocation.QUERY);
                        });
            }
            // loading the spec already checks that range filters map response fields to parameters of the operation,
            // and that parameter defaults match the parameters' schemas
            for (Map.Entry<String, JsonNode> parameterDefault : extension.path("parameterDefaults").properties()) {
                Assertions.assertThat(columns)
                        .as("default of %s in %s", parameterDefault.getKey(), httpPath)
                        .anySatisfy(column -> {
                            Assertions.assertThat(column.getSourceName()).isEqualTo(parameterDefault.getKey());
                            Assertions.assertThat(column.getParameterDefaults()).containsKey(httpPath);
                        });
            }
            if (!extension.has("sortParam")) {
                continue;
            }
            for (String parameter : List.of(extension.get("sortParam").asText(), extension.get("directionParam").asText())) {
                Assertions.assertThat(columns)
                        .as("%s parameter of %s", parameter, httpPath)
                        .anySatisfy(column -> {
                            Assertions.assertThat(column.getSourceName()).isEqualTo(parameter);
                            Assertions.assertThat(column.getOptionalPredicate()).containsEntry(httpPath, ParameterLocation.QUERY);
                        });
            }
            for (Map.Entry<String, JsonNode> sortValue : extension.get("sortValues").properties()) {
                Assertions.assertThat(columns)
                        .as("%s sorted by %s", httpPath, sortValue.getValue().asText())
                        .anySatisfy(column -> {
                            Assertions.assertThat(column.getSourceName()).isEqualTo(sortValue.getKey());
                            // TopN is pushed down without an opt-in only for types the server can't order differently than Trino
                            Assertions.assertThat(column.getType()).isEqualTo(TIMESTAMP_MILLIS);
                            // the field can also be a parameter of operations used for other statements, like INSERT
                            Assertions.assertThat(column.getRequiresPredicate()).doesNotContainKey(httpPath);
                            Assertions.assertThat(column.getOptionalPredicate()).doesNotContainKey(httpPath);
                        });
            }
        }
    }

    @Test
    public void testResponseRequiredPaths()
    {
        OpenApiSpec spec = loadSpecFile("specs/github.json");

        // every response has the field, but the column allows nulls, because INSERT statements can omit response fields
        for (String table : List.of("repos_pulls", "repos_issues")) {
            OpenApiTableHandle tableHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, table));
            Assertions.assertThat(tableHandle.getInsertPaths()).as("insert paths of %s", table).isNotEmpty();
            Assertions.assertThat(spec.getTables().get(table))
                    .as("updated_at of %s", table)
                    .filteredOn(column -> column.getName().equals("updated_at"))
                    .singleElement()
                    .satisfies(column -> {
                        Assertions.assertThat(column.getMetadata().isNullable()).isTrue();
                        Assertions.assertThat(column.isResponseRequired(tableHandle.getSelectPaths())).isTrue();
                    });
        }
        // merged_at is null until a pull request is merged
        OpenApiTableHandle pullsHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "repos_pulls"));
        Assertions.assertThat(spec.getTables().get("repos_pulls"))
                .filteredOn(column -> column.getName().equals("merged_at"))
                .singleElement()
                .satisfies(column -> Assertions.assertThat(column.isResponseRequired(pullsHandle.getSelectPaths())).isFalse());
    }

    @Test
    public void getJiraTables()
    {
        OpenApiSpec spec = loadSpec("jira.json");
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        Set<String> expected = Set.of(
                "rest_api_3_issue",
                "rest_api_3_project",
                "rest_api_3_search_jql");
        Assertions.assertThat(tables.keySet()).containsAll(expected);

        OpenApiTableHandle tableHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "rest_api_3_search_jql"));
        String path = "/rest/api/3/search/jql";
        // the POST operation is a search, but without the sqlOperation extension, the connector can't tell it apart from one creating resources
        Assertions.assertThat(tableHandle.getSelectPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.GET, path));
        Assertions.assertThat(tableHandle.getInsertPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.POST, path));
        Assertions.assertThat(tableHandle.getUpdatePaths()).isEmpty();
        Assertions.assertThat(tableHandle.getDeletePaths()).isEmpty();
        List<OpenApiColumn> columns = tables.get("rest_api_3_search_jql").stream()
                .map(column -> {
                    // compare only source types, so rebuild it without any other attribute
                    Schema<?> sourceType = new Schema<>();
                    sourceType.setType(column.getSourceType().getType());
                    return OpenApiColumn.builderFrom(column)
                            .setSourceType(sourceType)
                            // checked in testResponseRequiredPaths
                            .setResponseRequiredPaths(Set.of())
                            .build();
                })
                .toList();

        MapType schemaType = new MapType(VARCHAR, RowType.from(List.of(
                RowType.field("configuration", new MapType(VARCHAR, VARCHAR, new TypeOperators())),
                RowType.field("custom", VARCHAR),
                RowType.field("customId", BIGINT),
                RowType.field("items", VARCHAR),
                RowType.field("system", VARCHAR),
                RowType.field("type", VARCHAR))), new TypeOperators());
        // these fields are objects wrapped in allOf, which the parser merges into object schemas
        String linkType = "row(href varchar, \"iconClass\" varchar, id varchar, label varchar, \"styleClass\" varchar, title varchar, weight integer)";
        String userInterfaceType = "row(\"avatarUrl\" varchar, \"displayName\" varchar, \"displayNameKey\" varchar, id varchar, type varchar, url varchar)";
        Type changelogType = TESTING_TYPE_MANAGER.fromSqlType("row(histories array(row(" +
                "author row(\"accountId\" varchar, \"accountType\" varchar, active boolean, " +
                "\"avatarUrls\" row(\"16x16\" varchar, \"24x24\" varchar, \"32x32\" varchar, \"48x48\" varchar), " +
                "\"displayName\" varchar, \"emailAddress\" varchar, key varchar, name varchar, self varchar, \"timeZone\" varchar), " +
                "created timestamp(3), " +
                "\"historyMetadata\" row(\"activityDescription\" varchar, \"activityDescriptionKey\" varchar, actor " + userInterfaceType + ", cause " + userInterfaceType + ", " +
                "description varchar, \"descriptionKey\" varchar, \"emailDescription\" varchar, \"emailDescriptionKey\" varchar, \"extraData\" map(varchar, varchar), " +
                "generator " + userInterfaceType + ", type varchar), " +
                "id varchar, " +
                "items array(row(field varchar, \"fieldId\" varchar, fieldtype varchar, \"from\" varchar, \"fromString\" varchar, \"to\" varchar, \"toString\" varchar)))), " +
                "\"maxResults\" integer, \"startAt\" integer, total integer)");
        Type editmetaType = TESTING_TYPE_MANAGER.fromSqlType("row(fields map(varchar, row(" +
                "\"allowedValues\" array(varchar), \"autoCompleteUrl\" varchar, configuration map(varchar, varchar), \"defaultValue\" varchar, \"hasDefaultValue\" boolean, " +
                "key varchar, name varchar, operations array(varchar), required boolean, " +
                "schema row(configuration map(varchar, varchar), custom varchar, \"customId\" bigint, items varchar, system varchar, type varchar))))");
        Type operationsType = TESTING_TYPE_MANAGER.fromSqlType("row(\"linkGroups\" array(row(" +
                "groups array(varchar), header " + linkType + ", id varchar, links array(" + linkType + "), \"styleClass\" varchar, weight integer)))");
        ArrayType issuesType = new ArrayType(RowType.from(List.of(
                RowType.field("changelog", changelogType),
                RowType.field("editmeta", editmetaType),
                RowType.field("expand", VARCHAR),
                RowType.field("fields", new MapType(VARCHAR, VARCHAR, new TypeOperators())),
                RowType.field("fieldsToInclude", RowType.from(List.of(
                        RowType.field("actuallyIncluded", new ArrayType(VARCHAR)),
                        RowType.field("excluded", new ArrayType(VARCHAR)),
                        RowType.field("included", new ArrayType(VARCHAR))))),
                RowType.field("id", VARCHAR),
                RowType.field("key", VARCHAR),
                RowType.field("names", new MapType(VARCHAR, VARCHAR, new TypeOperators())),
                RowType.field("operations", operationsType),
                RowType.field("properties", new MapType(VARCHAR, VARCHAR, new TypeOperators())),
                RowType.field("renderedFields", new MapType(VARCHAR, VARCHAR, new TypeOperators())),
                RowType.field("schema", schemaType),
                RowType.field("self", VARCHAR),
                RowType.field("transitions", new ArrayType(VARCHAR)),
                RowType.field("versionedRepresentations", new MapType(VARCHAR, new MapType(VARCHAR, VARCHAR, new TypeOperators()), new TypeOperators())))));
        Assertions.assertThat(columns)
                .containsExactly(
                        OpenApiColumn.builder()
                                .setName("is_last").setSourceName("isLast")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .setComment("Indicates whether this is the last page of the paginated response.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("issues").setSourceName("issues")
                                .setType(issuesType).setSourceType(arraySchema)
                                .setIsNullable(true)
                                .setComment("The list of issues found by the search or reconsiliation.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("names").setSourceName("names")
                                .setType(new MapType(VARCHAR, VARCHAR, new TypeOperators())).setSourceType(objectSchema)
                                .setIsNullable(true)
                                .setComment("The ID and name of each field in the search results.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("next_page_token").setSourceName("nextPageToken")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment("Continuation token to fetch the next page. If this result represents the last or the only page this token will be null. This token will expire in 7 days.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("schema").setSourceName("schema")
                                .setType(schemaType).setSourceType(objectSchema)
                                .setIsNullable(true)
                                .setComment("The schema describing the field types in the search results.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("warnings").setSourceName("warnings")
                                .setType(new ArrayType(RowType.from(List.of(
                                        RowType.field("details", RowType.from(List.of(
                                                RowType.field("actual", BIGINT),
                                                RowType.field("arguments", VARCHAR),
                                                RowType.field("clause", VARCHAR),
                                                RowType.field("limit", BIGINT)))),
                                        RowType.field("message", VARCHAR),
                                        RowType.field("type", VARCHAR))))).setSourceType(arraySchema)
                                .setIsNullable(true)
                                .setComment("Experimental. Warnings generated during the search, e.g. when a JQL clause exceeded its argument limit or when the result set was truncated due to an ingestion limit. This field is currently rolling out behind a feature flag and may be absent, empty, or change shape without notice until generally available.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("jql").setSourceName("jql")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("max_results").setSourceName("maxResults")
                                .setType(INTEGER).setSourceType(intSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("fields").setSourceName("fields")
                                .setType(new ArrayType(VARCHAR)).setSourceType(arraySchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("expand").setSourceName("expand")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("properties").setSourceName("properties")
                                .setType(new ArrayType(VARCHAR)).setSourceType(arraySchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("fields_by_keys").setSourceName("fieldsByKeys")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("fail_fast").setSourceName("failFast")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("reconcile_issues").setSourceName("reconcileIssues")
                                .setType(new ArrayType(BIGINT)).setSourceType(arraySchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("include_archived_projects").setSourceName("includeArchivedProjects")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.GET, path), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build());
    }

    @Test
    public void getGalaxyTables()
    {
        OpenApiSpec spec = loadSpec("galaxy.json");
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        Set<String> expected = Set.of(
                "public_api_v1_catalog_schema_table",
                "public_api_v1_policy",
                "public_api_v1_catalog_schema",
                "public_api_v1_service_account",
                "public_api_v1_catalog_schema_discovery",
                "public_api_v1_schema_discovery:apply",
                "public_api_v1_role_rolegrant",
                "public_api_v1_cluster",
                "public_api_v1_user",
                "public_api_v1_catalog",
                "public_api_v1_tag",
                "public_api_v1_service_account_service_account_password",
                "public_api_v1_catalog_catalog_metadata",
                "public_api_v1_column_mask",
                "public_api_v1_catalog_schema_table_column",
                "public_api_v1_row_filter",
                "public_api_v1_role",
                "public_api_v1_schema_discovery",
                "public_api_v1_role_privilege");
        Assertions.assertThat(tables.keySet()).containsAll(expected);
    }

    @Test
    public void getPetstoreTables()
    {
        OpenApiSpec spec = loadSpec("petstore.yaml");
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        Set<String> expected = Set.of(
                "pet_upload_image",
                "pet_find_by_status",
                "pet_find_by_tags",
                "user_login",
                "store_order",
                "store_inventory",
                "user",
                "user_create_with_list",
                "pet");
        Assertions.assertThat(tables.keySet()).containsAll(expected);
        OpenApiTableHandle tableHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "pet"));
        String listPath = "/pet";
        String onePath = "/pet/{petId}";
        Assertions.assertThat(tableHandle.getSelectPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.GET, onePath));
        Assertions.assertThat(tableHandle.getInsertPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.POST, listPath), new HttpPath(PathItem.HttpMethod.POST, onePath));
        // the PUT operation without path parameters identifies the pet by the ID in the request body
        Assertions.assertThat(tableHandle.getUpdatePaths()).containsExactly(new HttpPath(PathItem.HttpMethod.PUT, listPath));
        Assertions.assertThat(tableHandle.getDeletePaths()).containsExactly(new HttpPath(PathItem.HttpMethod.DELETE, onePath));
        List<OpenApiColumn> petColumns = tables.get("pet").stream()
                .map(column -> {
                    // compare only source types, so rebuild it without any other attribute
                    Schema<?> sourceType = new Schema<>();
                    sourceType.setType(column.getSourceType().getType());
                    return OpenApiColumn.builderFrom(column)
                            .setSourceType(sourceType)
                            // checked in testResponseRequiredPaths
                            .setResponseRequiredPaths(Set.of())
                            .build();
                })
                .toList();
        RowType categoryType = RowType.from(List.of(
                RowType.field("id", BIGINT),
                RowType.field("name", VARCHAR)));
        ArrayType photosType = new ArrayType(VARCHAR);
        ArrayType tagsType = new ArrayType(categoryType);
        Assertions.assertThat(petColumns)
                .containsExactly(
                        OpenApiColumn.builder()
                                .setName("__trino_row_id")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setIsHidden(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("id").setSourceName("id")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, listPath), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.PUT, listPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("name").setSourceName("name")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setRequiresPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, listPath), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.PUT, listPath), ParameterLocation.BODY))
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.POST, onePath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("category").setSourceName("category")
                                .setType(categoryType).setSourceType(objectSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, listPath), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.PUT, listPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("photo_urls").setSourceName("photoUrls")
                                .setType(photosType).setSourceType(arraySchema)
                                .setRequiresPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, listPath), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.PUT, listPath), ParameterLocation.BODY))
                                .build(),
                        OpenApiColumn.builder()
                                .setName("tags").setSourceName("tags")
                                .setType(tagsType).setSourceType(arraySchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, listPath), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.PUT, listPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("status").setSourceName("status")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, listPath), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.POST, onePath), ParameterLocation.QUERY,
                                        new HttpPath(PathItem.HttpMethod.PUT, listPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment("pet status in the store")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("pet_id").setSourceName("petId")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setRequiresPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, onePath), ParameterLocation.PATH,
                                        new HttpPath(PathItem.HttpMethod.GET, onePath), ParameterLocation.PATH,
                                        new HttpPath(PathItem.HttpMethod.DELETE, onePath), ParameterLocation.PATH))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("api_key").setSourceName("api_key")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.DELETE, onePath), ParameterLocation.HEADER))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build());
    }

    @Test
    public void testArrayRequestBodies()
    {
        OpenApiSpec spec = loadSpec("petstore.yaml");

        Assertions.assertThat(spec.hasArrayRequestBody(new HttpPath(PathItem.HttpMethod.POST, "/user/createWithList"))).isTrue();
        Assertions.assertThat(spec.hasArrayRequestBody(new HttpPath(PathItem.HttpMethod.POST, "/user"))).isFalse();
        Assertions.assertThat(spec.hasArrayRequestBody(new HttpPath(PathItem.HttpMethod.GET, "/user/{username}"))).isFalse();
        Assertions.assertThat(spec.hasArrayRequestBody(new HttpPath(PathItem.HttpMethod.POST, "/missing"))).isFalse();
    }

    @Test
    public void getDatadogUnionTables()
    {
        OpenApiSpec spec = DATADOG_SPEC.get();

        // rules are a oneOf of standard and signal rules, which define queries as arrays of different objects;
        // request bodies don't include the default rule ID, so they're a different type
        RowType queryReqType = RowType.from(List.of(
                RowType.field("aggregation", VARCHAR),
                RowType.field("customQueryExtension", VARCHAR),
                RowType.field("dataSource", VARCHAR),
                RowType.field("distinctFields", new ArrayType(VARCHAR)),
                RowType.field("groupByFields", new ArrayType(VARCHAR)),
                RowType.field("hasOptionalGroupByFields", BOOLEAN),
                RowType.field("index", VARCHAR),
                RowType.field("indexes", new ArrayType(VARCHAR)),
                RowType.field("metric", VARCHAR),
                RowType.field("metrics", new ArrayType(VARCHAR)),
                RowType.field("name", VARCHAR),
                RowType.field("query", VARCHAR),
                RowType.field("correlatedByFields", new ArrayType(VARCHAR)),
                RowType.field("correlatedQueryIndex", INTEGER),
                RowType.field("ruleId", VARCHAR)));
        RowType queryType = RowType.from(List.of(
                RowType.field("aggregation", VARCHAR),
                RowType.field("customQueryExtension", VARCHAR),
                RowType.field("dataSource", VARCHAR),
                RowType.field("distinctFields", new ArrayType(VARCHAR)),
                RowType.field("groupByFields", new ArrayType(VARCHAR)),
                RowType.field("hasOptionalGroupByFields", BOOLEAN),
                RowType.field("index", VARCHAR),
                RowType.field("indexes", new ArrayType(VARCHAR)),
                RowType.field("metric", VARCHAR),
                RowType.field("metrics", new ArrayType(VARCHAR)),
                RowType.field("name", VARCHAR),
                RowType.field("query", VARCHAR),
                RowType.field("correlatedByFields", new ArrayType(VARCHAR)),
                RowType.field("correlatedQueryIndex", INTEGER),
                RowType.field("defaultRuleId", VARCHAR),
                RowType.field("ruleId", VARCHAR)));
        Assertions.assertThat(spec.getTables().get("api_v2_security_monitoring_rules"))
                .filteredOn(column -> !column.getMetadata().isHidden())
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("data", true),
                        Assertions.tuple("meta", true),
                        Assertions.tuple("page[size]", true),
                        Assertions.tuple("page[number]", true),
                        Assertions.tuple("query", true),
                        Assertions.tuple("sort", true),
                        Assertions.tuple("calculated_fields", true),
                        Assertions.tuple("cases", true),
                        Assertions.tuple("compatible_version", true),
                        Assertions.tuple("compliance_signal_options", true),
                        Assertions.tuple("created_at", true),
                        Assertions.tuple("creation_author_id", true),
                        Assertions.tuple("custom_message", true),
                        Assertions.tuple("custom_name", true),
                        Assertions.tuple("default_tags", true),
                        Assertions.tuple("deprecation_date", true),
                        Assertions.tuple("filters", true),
                        Assertions.tuple("group_signals_by", true),
                        Assertions.tuple("has_extended_title", true),
                        Assertions.tuple("id", true),
                        Assertions.tuple("is_default", true),
                        Assertions.tuple("is_deleted", true),
                        Assertions.tuple("is_enabled", true),
                        Assertions.tuple("message", true),
                        Assertions.tuple("name", true),
                        Assertions.tuple("options", true),
                        Assertions.tuple("queries", true),
                        Assertions.tuple("reference_tables", true),
                        Assertions.tuple("scheduling_options", true),
                        Assertions.tuple("tags", true),
                        Assertions.tuple("third_party_cases", true),
                        Assertions.tuple("type", true),
                        Assertions.tuple("update_author_id", true),
                        Assertions.tuple("updated_at", true),
                        Assertions.tuple("version", true),
                        Assertions.tuple("rule_id", true),
                        Assertions.tuple("queries_req", true),
                        Assertions.tuple("version_req", true));
        Assertions.assertThat(spec.getTables().get("api_v2_security_monitoring_rules"))
                .filteredOn(column -> column.getName().startsWith("queries") || column.getName().startsWith("version"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("queries", new ArrayType(queryType)),
                        Assertions.tuple("version", BIGINT),
                        Assertions.tuple("queries_req", new ArrayType(queryReqType)),
                        Assertions.tuple("version_req", INTEGER));
    }

    @Test
    public void getDatadogPaginatedTables()
    {
        OpenApiSpec spec = DATADOG_SPEC.get();

        // dev/specs/datadog.patch.json renames x-pagination to x-trino, so rows are read from the results path, like data
        HttpPath auditPath = new HttpPath(PathItem.HttpMethod.GET, "/api/v2/audit/events");
        Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, "api_v2_audit_events")).get(auditPath))
                .isNotNull()
                .extracting(Pagination::limitParam, Pagination::cursorParam, Pagination::nextCursorPath, Pagination::sorting)
                .containsExactly(
                        Optional.of("page[limit]"),
                        Optional.of("page[cursor]"),
                        Optional.of(new ResponsePath.Body(JsonPointer.compile("/meta/page/after"))),
                        Optional.of(Sorting.builder()
                                .setSortParam("sort")
                                .setSortValues(Map.of(
                                        "attributes.timestamp", Sorting.SortField.builder()
                                                .setAscendingValue("timestamp")
                                                .setDescendingValue("-timestamp")
                                                .build()))
                                .setNullsOrder(Sorting.NullsOrder.LAST)
                                .build()));
        Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, "api_v2_cases")).get(new HttpPath(PathItem.HttpMethod.GET, "/api/v2/cases")).sorting())
                .contains(Sorting.builder()
                        .setSortParam("sort[field]")
                        .setSortValues(Map.of("attributes.created_at", Sorting.SortField.ofValue("created_at")))
                        .setDirectionParam("sort[asc]")
                        .setAscendingValue("true")
                        .setDescendingValue("false")
                        .setNullsOrder(Sorting.NullsOrder.LAST)
                        .build());
        Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, "api_v2_catalog_entity")).get(new HttpPath(PathItem.HttpMethod.GET, "/api/v2/catalog/entity")))
                .extracting(Pagination::limitParam, Pagination::offsetParam)
                .containsExactly(Optional.of("page[limit]"), Optional.of("page[offset]"));
        Assertions.assertThat(spec.getTables().get("api_v2_audit_events"))
                .extracting(OpenApiColumn::getName)
                .contains("id", "type", "attributes")
                .doesNotContain("data");
        // paginated POST operations are searches, so the patch marks them for SELECT instead of INSERT
        HttpPath auditSearchPath = new HttpPath(PathItem.HttpMethod.POST, "/api/v2/audit/events/search");
        OpenApiTableHandle auditSearchHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "api_v2_audit_events_search"));
        Assertions.assertThat(auditSearchHandle.getSelectPaths()).containsExactly(auditSearchPath);
        Assertions.assertThat(auditSearchHandle.getInsertPaths()).isEmpty();
        // the Datadog patch keeps pageParam only where pageStart is 1
        Assertions.assertThat(spec.getTables().get("api_v2_cases"))
                .filteredOn(OpenApiColumn::isPageNumber)
                .extracting(OpenApiColumn::getName)
                .containsExactly("page[number]");
        Assertions.assertThat(spec.getTables().get("api_v2_team"))
                .filteredOn(OpenApiColumn::isPageNumber)
                .isEmpty();
    }

    @Test
    public void getDatadogTables()
    {
        OpenApiSpec spec = DATADOG_SPEC.get();
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        Set<String> expected = Set.of(
                "api_v2_events",
                "api_v2_team",
                "api_v2_metrics",
                "api_v2_query_timeseries");
        Assertions.assertThat(tables.keySet()).containsAll(expected);
        OpenApiTableHandle tableHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "api_v2_query_timeseries"));
        String path = "/api/v2/query/timeseries";
        // the query uses POST, which is used for SELECT only when marked with the sqlOperation extension
        Assertions.assertThat(tableHandle.getSelectPaths()).isEmpty();
        Assertions.assertThat(tableHandle.getInsertPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.POST, path));
        Assertions.assertThat(tableHandle.getUpdatePaths()).isEmpty();
        Assertions.assertThat(tableHandle.getDeletePaths()).isEmpty();
        List<OpenApiColumn> columns = tables.get("api_v2_query_timeseries").stream()
                .map(column -> {
                    // compare only source types, so rebuild it without any other attribute
                    Schema<?> sourceType = new Schema<>();
                    sourceType.setType(column.getSourceType().getType());
                    return OpenApiColumn.builderFrom(column)
                            .setSourceType(sourceType)
                            // checked in testResponseRequiredPaths
                            .setResponseRequiredPaths(Set.of())
                            .build();
                })
                .toList();
        RowType dataType = RowType.from(List.of(
                RowType.field("attributes", RowType.from(List.of(
                        RowType.field("series", new ArrayType(RowType.from(List.of(
                                RowType.field("group_tags", new ArrayType(VARCHAR)),
                                RowType.field("query_index", INTEGER),
                                RowType.field("unit", new ArrayType(RowType.from(List.of(
                                        RowType.field("family", VARCHAR),
                                        RowType.field("name", VARCHAR),
                                        RowType.field("plural", VARCHAR),
                                        RowType.field("scale_factor", DOUBLE),
                                        RowType.field("short_name", VARCHAR))))))))),
                        RowType.field("times", new ArrayType(BIGINT)),
                        RowType.field("values", new ArrayType(new ArrayType(DOUBLE)))))),
                RowType.field("type", VARCHAR)));
        RowType dataReqType = RowType.from(List.of(
                RowType.field("attributes", RowType.from(List.of(
                        RowType.field("formulas", new ArrayType(RowType.from(List.of(
                                RowType.field("formula", VARCHAR),
                                RowType.field("limit", RowType.from(List.of(
                                        RowType.field("count", INTEGER),
                                        RowType.field("order", VARCHAR)))))))),
                        RowType.field("from", BIGINT),
                        RowType.field("interval", BIGINT),
                        // queries are a oneOf of metrics, events, APM, SLO, and other queries, which are merged into a single row;
                        // group_by is an array of objects in events queries, and an array of strings in other ones, so it's serialized JSON
                        RowType.field("queries", new ArrayType(RowType.from(List.of(
                                RowType.field("cross_org_uuids", new ArrayType(VARCHAR)),
                                RowType.field("data_source", VARCHAR),
                                RowType.field("name", VARCHAR),
                                RowType.field("query", VARCHAR),
                                RowType.field("compute", RowType.from(List.of(
                                        RowType.field("aggregation", VARCHAR),
                                        RowType.field("interval", BIGINT),
                                        RowType.field("metric", VARCHAR)))),
                                RowType.field("group_by", VARCHAR),
                                RowType.field("indexes", new ArrayType(VARCHAR)),
                                RowType.field("search", RowType.from(List.of(
                                        RowType.field("query", VARCHAR)))),
                                RowType.field("env", VARCHAR),
                                RowType.field("operation_name", VARCHAR),
                                RowType.field("primary_tag_name", VARCHAR),
                                RowType.field("primary_tag_value", VARCHAR),
                                RowType.field("resource_name", VARCHAR),
                                RowType.field("service", VARCHAR),
                                RowType.field("stat", VARCHAR),
                                RowType.field("operation_mode", VARCHAR),
                                RowType.field("peer_tags", new ArrayType(VARCHAR)),
                                RowType.field("query_filter", VARCHAR),
                                RowType.field("resource_hash", VARCHAR),
                                RowType.field("span_kind", VARCHAR),
                                RowType.field("is_upstream", BOOLEAN),
                                RowType.field("additional_query_filters", VARCHAR),
                                RowType.field("group_mode", VARCHAR),
                                RowType.field("measure", VARCHAR),
                                RowType.field("slo_id", VARCHAR),
                                RowType.field("slo_query_type", VARCHAR),
                                RowType.field("is_normalized_cpu", BOOLEAN),
                                RowType.field("limit", BIGINT),
                                RowType.field("metric", VARCHAR),
                                RowType.field("sort", VARCHAR),
                                RowType.field("tag_filters", new ArrayType(VARCHAR)),
                                RowType.field("text_filter", VARCHAR))))),
                        RowType.field("to", BIGINT)))),
                RowType.field("type", VARCHAR)));
        Assertions.assertThat(columns)
                .containsExactly(
                        OpenApiColumn.builder()
                                .setName("data").setSourceName("data")
                                .setType(dataType).setSourceType(objectSchema)
                                .setIsNullable(true)
                                .setComment("A message containing the response to a timeseries query.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("errors").setSourceName("errors")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setIsNullable(true)
                                .setComment("The error generated by the request.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("data_req").setSourceName("data")
                                .setType(dataReqType).setSourceType(objectSchema)
                                .setRequiresPredicate(Map.of(new HttpPath(PathItem.HttpMethod.POST, path), ParameterLocation.BODY))
                                .setComment("A single timeseries query to be executed.")
                                .setIsRequestOnly(true)
                                .build());
    }

    @Test
    public void getCloudflareTables()
    {
        OpenApiSpec spec = loadSpecFile("specs/cloudflare.json");
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        Set<String> expected = Set.of(
                "accounts",
                "certificates",
                "user",
                "zones");
        Assertions.assertThat(tables.keySet()).containsAll(expected);
        // both paths map to accounts_billable_usage
        Assertions.assertThat(spec.getTableHandle(schemaTableName(SCHEMA_NAME, "accounts_billable_usage")).getSelectPaths())
                .containsExactly(new HttpPath(PathItem.HttpMethod.GET, "/accounts/{account_id}/billable-usage"));
        Assertions.assertThat(spec.getTableHandle(schemaTableName(SCHEMA_NAME, "accounts_billable_usage_2")).getSelectPaths())
                .containsExactly(new HttpPath(PathItem.HttpMethod.GET, "/accounts/{account_id}/billable/usage"));
        OpenApiTableHandle tableHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "zones"));
        String listPath = "/zones";
        String onePath = "/zones/{zone_id}";
        Assertions.assertThat(tableHandle.getSelectPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.GET, listPath), new HttpPath(PathItem.HttpMethod.GET, onePath));
        Assertions.assertThat(tableHandle.getInsertPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.POST, listPath));
        Assertions.assertThat(tableHandle.getUpdatePaths()).containsExactly(new HttpPath(PathItem.HttpMethod.PATCH, onePath));
        Assertions.assertThat(tableHandle.getDeletePaths()).containsExactly(new HttpPath(PathItem.HttpMethod.DELETE, onePath));
        List<OpenApiColumn> columns = tables.get("zones").stream()
                .map(column -> {
                    // compare only source types, so rebuild it without any other attribute
                    Schema<?> sourceType = new Schema<>();
                    sourceType.setType(column.getSourceType().getType());
                    return OpenApiColumn.builderFrom(column)
                            .setSourceType(sourceType)
                            // checked in testResponseRequiredPaths
                            .setResponseRequiredPaths(Set.of())
                            .build();
                })
                .toList();
        RowType resultType = RowType.from(List.of(
                RowType.field("account", RowType.from(List.of(
                        RowType.field("id", VARCHAR),
                        RowType.field("name", VARCHAR)))),
                RowType.field("activated_on", TIMESTAMP_MILLIS),
                RowType.field("cname_suffix", VARCHAR),
                RowType.field("created_on", TIMESTAMP_MILLIS),
                RowType.field("development_mode", createDecimalType(38, 10)),
                RowType.field("id", VARCHAR),
                RowType.field("meta", RowType.from(List.of(
                        RowType.field("cdn_only", BOOLEAN),
                        RowType.field("custom_certificate_quota", BIGINT),
                        RowType.field("dns_only", BOOLEAN),
                        RowType.field("foundation_dns", BOOLEAN),
                        RowType.field("page_rule_quota", BIGINT),
                        RowType.field("phishing_detected", BOOLEAN),
                        RowType.field("step", BIGINT)))),
                RowType.field("modified_on", TIMESTAMP_MILLIS),
                RowType.field("name", VARCHAR),
                RowType.field("name_servers", new ArrayType(VARCHAR)),
                RowType.field("original_dnshost", VARCHAR),
                RowType.field("original_name_servers", new ArrayType(VARCHAR)),
                RowType.field("original_registrar", VARCHAR),
                RowType.field("owner", RowType.from(List.of(
                        RowType.field("id", VARCHAR),
                        RowType.field("name", VARCHAR),
                        RowType.field("type", VARCHAR)))),
                RowType.field("paused", BOOLEAN),
                RowType.field("permissions", new ArrayType(VARCHAR)),
                RowType.field("plan", VARCHAR),
                RowType.field("status", VARCHAR),
                RowType.field("tenant", VARCHAR),
                RowType.field("tenant_unit", VARCHAR),
                RowType.field("type", VARCHAR),
                RowType.field("vanity_name_servers", new ArrayType(VARCHAR)),
                RowType.field("verification_key", VARCHAR)));
        RowType result3Type = RowType.from(List.of(
                RowType.field("id", VARCHAR)));
        RowType resultInfoType = RowType.from(List.of(
                RowType.field("count", createDecimalType(38, 10)),
                RowType.field("page", createDecimalType(38, 10)),
                RowType.field("per_page", createDecimalType(38, 10)),
                RowType.field("total_count", createDecimalType(38, 10)),
                RowType.field("total_pages", createDecimalType(38, 10))));
        Assertions.assertThat(columns)
                .containsExactly(
                        OpenApiColumn.builder()
                                .setName("__trino_row_id")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setIsHidden(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("errors").setSourceName("errors")
                                .setType(new ArrayType(RowType.from(List.of(
                                        RowType.field("code", BIGINT),
                                        RowType.field("message", VARCHAR))))).setSourceType(arraySchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("messages").setSourceName("messages")
                                .setType(new ArrayType(RowType.from(List.of(
                                        RowType.field("code", BIGINT),
                                        RowType.field("message", VARCHAR))))).setSourceType(arraySchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("success").setSourceName("success")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setIsNullable(true)
                                .setComment("Whether the API call was successful.")
                                .build(),
                        OpenApiColumn.builder()
                                .setName("result_info").setSourceName("result_info")
                                .setType(resultInfoType).setSourceType(objectSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("result").setSourceName("result")
                                .setType(new ArrayType(resultType)).setSourceType(arraySchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("result_2").setSourceName("result")
                                .setType(resultType).setSourceType(objectSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("result_3").setSourceName("result")
                                .setType(result3Type).setSourceType(objectSchema)
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("name").setSourceName("name")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setRequiresPredicate(Map.of(new HttpPath(PathItem.HttpMethod.POST, listPath), ParameterLocation.BODY))
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        A domain name. Optional filter operators can be provided to extend refine the search:
                                          * `equal` (default)
                                          * `not_equal`
                                          * `starts_with`
                                          * `ends_with`
                                          * `contains`
                                          * `starts_with_case_sensitive`
                                          * `ends_with_case_sensitive`
                                          * `contains_case_sensitive`
                                        """)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("status").setSourceName("status")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment("Specify a zone status to filter by.")
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("type").setSourceName("type")
                                .setType(new ArrayType(VARCHAR)).setSourceType(arraySchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setParameterStyles(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), new ParameterStyle(Parameter.StyleEnum.FORM, false)))
                                .setIsNullable(true)
                                .setComment("Zone types to filter by. Multiple types can be specified as a comma-separated list (e.g., ?type=full,partial,secondary). When this parameter is not provided, zones with type \"internal\" are excluded from the results.")
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("type_2").setSourceName("type")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.POST, listPath), ParameterLocation.BODY,
                                        new HttpPath(PathItem.HttpMethod.PATCH, onePath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        A full zone implies that DNS is hosted with Cloudflare. A partial zone is
                                        typically a partner-hosted zone or a CNAME setup.
                                        """)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("account.id").setSourceName("account.id")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment("Filter by an account ID.")
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("account.name").setSourceName("account.name")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        An account Name. Optional filter operators can be provided to extend refine the search:
                                          * `equal` (default)
                                          * `not_equal`
                                          * `starts_with`
                                          * `ends_with`
                                          * `contains`
                                          * `starts_with_case_sensitive`
                                          * `ends_with_case_sensitive`
                                          * `contains_case_sensitive`
                                        """)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("page").setSourceName("page")
                                .setType(createDecimalType(38, 10)).setSourceType(numberSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment("Page number of paginated results.")
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("per_page").setSourceName("per_page")
                                .setType(createDecimalType(38, 10)).setSourceType(numberSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment("Number of zones per page.")
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("order").setSourceName("order")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment("Field to order zones by.")
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("direction").setSourceName("direction")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment("Direction to order zones.")
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("match").setSourceName("match")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.GET, listPath), ParameterLocation.QUERY))
                                .setIsNullable(true)
                                .setComment("Whether to match all search requirements or at least one (any).")
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("account").setSourceName("account")
                                .setType(RowType.from(List.of(
                                        RowType.field("id", VARCHAR)))).setSourceType(objectSchema)
                                .setRequiresPredicate(Map.of(new HttpPath(PathItem.HttpMethod.POST, listPath), ParameterLocation.BODY))
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("zone_id").setSourceName("zone_id")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                // TODO we've merged /zones and /zones/{zone_id} and now we require zone_id for /zones, which is wrong
                                .setRequiresPredicate(Map.of(
                                        new HttpPath(PathItem.HttpMethod.GET, onePath), ParameterLocation.PATH,
                                        new HttpPath(PathItem.HttpMethod.PATCH, onePath), ParameterLocation.PATH,
                                        new HttpPath(PathItem.HttpMethod.DELETE, onePath), ParameterLocation.PATH))
                                .setIsNullable(true)
                                .setComment("Identifier")
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("paused").setSourceName("paused")
                                .setType(BOOLEAN).setSourceType(booleanSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, onePath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        Indicates whether the zone is only using Cloudflare DNS services. A
                                        true value means the zone will not receive security or performance
                                        benefits.
                                        """)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("plan").setSourceName("plan")
                                .setType(RowType.from(List.of(
                                        RowType.field("id", VARCHAR)))).setSourceType(objectSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, onePath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        (Deprecated) Please use the `/zones/{zone_id}/subscription` API
                                        to update a zone's plan. Changing this value will create/cancel
                                        associated subscriptions. To view available plans for this zone,
                                        see Zone Plans.
                                        """)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("vanity_name_servers").setSourceName("vanity_name_servers")
                                .setType(new ArrayType(VARCHAR)).setSourceType(arraySchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.PATCH, onePath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .setComment(
                                        """
                                        An array of domains used for custom name servers. This is only
                                        available for Business and Enterprise plans.""")
                                .setIsRequestOnly(true)
                                .build());
    }

    @Test
    public void getOpenMeteoTables()
    {
        OpenApiSpec spec = loadSpec("openmeteo.yml");
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        Assertions.assertThat(tables.keySet()).containsExactly("v1_forecast");
        OpenApiTableHandle tableHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "v1_forecast"));
        HttpPath path = new HttpPath(PathItem.HttpMethod.GET, "/v1/forecast");
        Assertions.assertThat(tableHandle.getSelectPaths()).containsExactly(path);
        Assertions.assertThat(tableHandle.getInsertPaths()).isEmpty();
        Assertions.assertThat(tableHandle.getUpdatePaths()).isEmpty();
        Assertions.assertThat(tableHandle.getDeletePaths()).isEmpty();
        List<OpenApiColumn> columns = tables.get("v1_forecast");
        // latitude and longitude are numbers in responses, but strings in requests, since they can hold several comma separated coordinates
        Assertions.assertThat(columns)
                .filteredOn(column -> !(column.getType() instanceof RowType))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("latitude", REAL),
                        Assertions.tuple("longitude", REAL),
                        Assertions.tuple("elevation", REAL),
                        Assertions.tuple("generationtime_ms", REAL),
                        Assertions.tuple("utc_offset_seconds", BIGINT),
                        Assertions.tuple("timezone", VARCHAR),
                        Assertions.tuple("timezone_abbreviation", VARCHAR),
                        Assertions.tuple("latitude_req", VARCHAR),
                        Assertions.tuple("longitude_req", VARCHAR),
                        Assertions.tuple("hourly_req", new ArrayType(VARCHAR)),
                        Assertions.tuple("daily_req", new ArrayType(VARCHAR)),
                        Assertions.tuple("current_req", new ArrayType(VARCHAR)),
                        Assertions.tuple("minutely_15_req", new ArrayType(VARCHAR)),
                        Assertions.tuple("temperature_unit", VARCHAR),
                        Assertions.tuple("wind_speed_unit", VARCHAR),
                        Assertions.tuple("precipitation_unit", VARCHAR),
                        Assertions.tuple("timeformat", VARCHAR),
                        Assertions.tuple("past_days", BIGINT),
                        Assertions.tuple("forecast_days", BIGINT),
                        Assertions.tuple("past_hours", BIGINT),
                        Assertions.tuple("forecast_hours", BIGINT),
                        Assertions.tuple("start_date", DATE),
                        Assertions.tuple("end_date", DATE),
                        Assertions.tuple("tilt", REAL),
                        Assertions.tuple("azimuth", REAL),
                        Assertions.tuple("cell_selection", VARCHAR),
                        Assertions.tuple("apikey", VARCHAR),
                        Assertions.tuple("models", new ArrayType(VARCHAR)));
        Assertions.assertThat(columns)
                .filteredOn(column -> !column.getRequiresPredicate().isEmpty())
                .extracting(OpenApiColumn::getName, OpenApiColumn::getRequiresPredicate)
                .containsExactly(
                        Assertions.tuple("latitude_req", Map.of(path, ParameterLocation.QUERY)),
                        Assertions.tuple("longitude_req", Map.of(path, ParameterLocation.QUERY)));
        // list parameters, like hourly, select the variables returned in the response, as comma separated values
        Assertions.assertThat(columns)
                .filteredOn(column -> column.getName().endsWith("_req") && column.getType() instanceof ArrayType)
                .allSatisfy(column -> Assertions.assertThat(column.getParameterStyles())
                        .containsExactly(Map.entry(path, new ParameterStyle(Parameter.StyleEnum.FORM, false))));

        // the hourly variables are too many to list, so check only a few of them, and that units are declared for all of them
        Assertions.assertThat(columns)
                .filteredOn(column -> column.getType() instanceof RowType)
                .extracting(OpenApiColumn::getName, column -> ((RowType) column.getType()).getFields().size())
                .containsExactly(
                        Assertions.tuple("hourly", 356),
                        Assertions.tuple("hourly_units", 356),
                        Assertions.tuple("daily", 23),
                        Assertions.tuple("daily_units", 23),
                        Assertions.tuple("current", 17),
                        Assertions.tuple("current_units", 16),
                        Assertions.tuple("minutely_15", 27),
                        Assertions.tuple("minutely_15_units", 27));
        Assertions.assertThat(rowFields(columns, "hourly"))
                .startsWith(
                        Assertions.tuple("time", new ArrayType(VARCHAR)),
                        Assertions.tuple("temperature_2m", new ArrayType(REAL)),
                        Assertions.tuple("temperature_2m_min", new ArrayType(REAL)),
                        Assertions.tuple("temperature_2m_max", new ArrayType(REAL)),
                        Assertions.tuple("relative_humidity_2m", new ArrayType(REAL)))
                .contains(
                        Assertions.tuple("weather_code", new ArrayType(BIGINT)),
                        Assertions.tuple("is_day", new ArrayType(BIGINT)));
        Assertions.assertThat(rowFields(columns, "daily"))
                .startsWith(
                        Assertions.tuple("time", new ArrayType(VARCHAR)),
                        Assertions.tuple("weather_code", new ArrayType(BIGINT)),
                        Assertions.tuple("temperature_2m_max", new ArrayType(REAL)),
                        Assertions.tuple("temperature_2m_min", new ArrayType(REAL)));
        Assertions.assertThat(rowFields(columns, "current"))
                .startsWith(
                        Assertions.tuple("time", VARCHAR),
                        Assertions.tuple("interval", BIGINT),
                        Assertions.tuple("temperature_2m", REAL),
                        Assertions.tuple("relative_humidity_2m", REAL))
                .contains(Assertions.tuple("weather_code", BIGINT));
        for (String name : List.of("hourly", "daily", "minutely_15")) {
            Assertions.assertThat(rowFields(columns, name + "_units"))
                    .as("units of %s", name)
                    .containsExactlyElementsOf(rowFields(columns, name).stream()
                            .map(field -> Assertions.tuple(field.toList().getFirst(), VARCHAR))
                            .toList());
        }
    }

    @Test
    public void testPathParams()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /namespaces/{namespace}/indexes/{index}/search:
                    post:
                      operationId: index_search
                      parameters:
                      - explode: false
                        in: path
                        name: namespace
                        required: true
                        schema:
                          type: string
                        style: simple
                      - explode: false
                        in: path
                        name: index
                        required: true
                        schema:
                          type: string
                        style: simple
                      requestBody:
                        content:
                          application/json:
                            schema:
                              $ref: '#/components/schemas/SearchRequest'
                        description: ""
                        required: true
                      responses:
                        "200":
                          content:
                            application/json:
                              schema:
                                $ref: '#/components/schemas/IndexSearchResponse'
                          description: Index search results
                        "500":
                          description: Unable to search index
                      summary: Search a vector index in a namespace
                components:
                  schemas:
                    SearchRequest:
                      type: object
                      properties:
                        id:
                          type: integer
                          format: int64
                    IndexSearchResponse:
                      type: object
                      properties:
                        id:
                          type: integer
                          format: int64
                """;
        OpenApiSpec spec = parseSpec(specContents);
        Map<String, List<OpenApiColumn>> tables = spec.getTables();

        String postPath = "/namespaces/{namespace}/indexes/{index}/search";
        OpenApiTableHandle tableHandle = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "namespaces_indexes_search"));
        // a POST search without the sqlOperation extension can't be told apart from an operation with side effects, so it's not used for SELECT
        Assertions.assertThat(tableHandle.getSelectPaths()).isEmpty();
        Assertions.assertThat(tableHandle.getInsertPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.POST, postPath));
        Assertions.assertThat(tableHandle.getUpdatePaths()).isEmpty();
        Assertions.assertThat(tableHandle.getDeletePaths()).isEmpty();

        Set<String> expected = Set.of("namespaces_indexes_search");
        Assertions.assertThat(tables.keySet()).containsAll(expected);
        List<OpenApiColumn> columns = tables.get("namespaces_indexes_search").stream()
                .map(column -> {
                    // compare only source types, so rebuild it without any other attribute
                    Schema<?> sourceType = new Schema<>();
                    sourceType.setType(column.getSourceType().getType());
                    return OpenApiColumn.builderFrom(column)
                            .setSourceType(sourceType)
                            // checked in testResponseRequiredPaths
                            .setResponseRequiredPaths(Set.of())
                            .build();
                })
                .toList();
        Assertions.assertThat(columns)
                .containsExactly(
                        OpenApiColumn.builder()
                                .setName("id").setSourceName("id")
                                .setType(BIGINT).setSourceType(intSchema)
                                .setOptionalPredicate(Map.of(new HttpPath(PathItem.HttpMethod.POST, postPath), ParameterLocation.BODY))
                                .setIsNullable(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("namespace").setSourceName("namespace")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setRequiresPredicate(Map.of(new HttpPath(PathItem.HttpMethod.POST, postPath), ParameterLocation.PATH))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build(),
                        OpenApiColumn.builder()
                                .setName("index").setSourceName("index")
                                .setType(VARCHAR).setSourceType(stringSchema)
                                .setRequiresPredicate(Map.of(new HttpPath(PathItem.HttpMethod.POST, postPath), ParameterLocation.PATH))
                                .setIsNullable(true)
                                .setIsRequestOnly(true)
                                .build());
    }

    @Test
    public void testNormalizedNameCollisions()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: fooBar
                        schema:
                          type: string
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    foo-bar:
                                      type: string
                                    foo_bar:
                                      type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().get("items"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getSourceName)
                .containsExactly(
                        Assertions.tuple("foo_bar", "foo-bar"),
                        Assertions.tuple("foo_bar_2", "foo_bar"),
                        Assertions.tuple("foo_bar_3", "fooBar"));
    }

    @Test
    public void testSpecWithoutComponents()
    {
        OpenApiSpec spec = parseSpec(itemsSpec(""));

        assertItemsTable(spec);
        Assertions.assertThat(spec.getSecuritySchemas()).isEmpty();
    }

    @Test
    public void testComponentsWithoutSchemas()
    {
        OpenApiSpec spec = parseSpec(itemsSpec(
                """
                components:
                  parameters:
                    limit:
                      in: query
                      name: limit
                      schema:
                        type: integer
                """));

        assertItemsTable(spec);
        Assertions.assertThat(spec.getSecuritySchemas()).isEmpty();
    }

    @Test
    public void testSpecWithoutPaths()
    {
        OpenApiSpec spec = parseSpec(
                """
                openapi: 3.1.0
                info:
                  title: test
                  version: 1.0
                components:
                  securitySchemes:
                    basicAuth:
                      type: http
                      scheme: basic
                """);

        Assertions.assertThat(spec.getTables()).isEmpty();
        Assertions.assertThat(spec.getPathSecurityRequirements()).isEmpty();
        Assertions.assertThat(spec.getSecuritySchemas()).containsOnlyKeys("basicAuth");
    }

    @Test
    public void testArrayReferencedInAllOf(@TempDir Path tempDir)
            throws IOException
    {
        // like in the Cloudflare spec, which also merges references with inline arrays
        Path specFile = Files.writeString(tempDir.resolve("spec.yaml"), allOfArraysSpec());
        OpenApiSpec spec = loadSpecFile(specFile.toString());

        Assertions.assertThat(spec.getTables().get("items"))
                .filteredOn(column -> !column.getMetadata().isHidden())
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("name", VARCHAR),
                        Assertions.tuple("tags", new ArrayType(VARCHAR)),
                        Assertions.tuple("labels", new ArrayType(VARCHAR)));
    }

    @Test
    public void testParserDropsItemsOfArraysInAllOf()
    {
        // OpenApiSpec.parse() merges such alternatives itself, so if this fails after upgrading the parser, that workaround can be removed
        ParseOptions parseOptions = new ParseOptions();
        parseOptions.setResolveFully(true);
        SwaggerParseResult result = new OpenAPIV3Parser().readContents(allOfArraysSpec(), null, parseOptions);
        Schema<?> item = result.getOpenAPI().getComponents().getSchemas().get("Item");

        Assertions.assertThat(List.of("tags", "labels"))
                .allSatisfy(name -> {
                    Schema<?> property = (Schema<?>) item.getProperties().get(name);
                    Assertions.assertThat(property.getType()).isEqualTo("array");
                    Assertions.assertThat(property.getItems()).isNull();
                });
    }

    private static String allOfArraysSpec()
    {
        return """
               openapi: 3.0.3
               info:
                 title: test
                 version: 1.0
               paths:
                 /items:
                   get:
                     responses:
                       '200':
                         description: OK
                         content:
                           application/json:
                             schema:
                               type: array
                               items:
                                 $ref: '#/components/schemas/Item'
                   post:
                     requestBody:
                       content:
                         application/json:
                           schema:
                             $ref: '#/components/schemas/Item'
                     responses:
                       '200':
                         description: OK
               components:
                 schemas:
                   Item:
                     type: object
                     properties:
                       name:
                         type: string
                       tags:
                         allOf:
                           - $ref: '#/components/schemas/Tags'
                       labels:
                         allOf:
                           - $ref: '#/components/schemas/Tags'
                           - type: array
                             items:
                               type: string
                             default: []
                   Tags:
                     type: array
                     items:
                       type: string
               """;
    }

    @Test
    public void testOpenApi31TypesMatchOpenApi30()
    {
        RowType objectType = RowType.from(List.of(
                RowType.field("int64", BIGINT),
                RowType.field("boolean", BOOLEAN),
                RowType.field("float", REAL)));
        RowType dimensionsType = RowType.from(List.of(
                RowType.field("width", DOUBLE),
                RowType.field("height", DOUBLE)));
        List<OpenApiColumn> columns30 = parseSpec(typesSpec("3.0.3")).getTables().get("types");
        List<OpenApiColumn> columns31 = parseSpec(typesSpec("3.1.0")).getTables().get("types");

        Assertions.assertThat(columns30)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("integer", BIGINT),
                        Assertions.tuple("int32", INTEGER),
                        Assertions.tuple("int64", BIGINT),
                        Assertions.tuple("uint32", BIGINT),
                        Assertions.tuple("uint64", createDecimalType(20, 0)),
                        Assertions.tuple("number", createDecimalType(38, 10)),
                        Assertions.tuple("float", REAL),
                        Assertions.tuple("double", DOUBLE),
                        Assertions.tuple("boolean", BOOLEAN),
                        Assertions.tuple("string", VARCHAR),
                        Assertions.tuple("date", DATE),
                        Assertions.tuple("date_time", TIMESTAMP_MILLIS),
                        Assertions.tuple("integers", new ArrayType(BIGINT)),
                        Assertions.tuple("object", objectType),
                        Assertions.tuple("objects", new ArrayType(objectType)),
                        Assertions.tuple("map", new MapType(VARCHAR, DOUBLE, new TypeOperators())),
                        Assertions.tuple("empty_object", VARCHAR),
                        Assertions.tuple("open_object", VARCHAR),
                        Assertions.tuple("closed_object", RowType.from(List.of(RowType.field("name", VARCHAR)))),
                        Assertions.tuple("dimensions", dimensionsType));
        Assertions.assertThat(columns31)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactlyElementsOf(columns30.stream()
                        .map(column -> Assertions.tuple(column.getName(), column.getType()))
                        .toList());
        // rows are decoded and serialized using the properties of the source schema, in the order of the row fields
        Assertions.assertThat(columns31)
                .filteredOn(column -> column.getType() instanceof RowType)
                .allSatisfy(column -> Assertions.assertThat(column.getSourceType().getProperties().keySet())
                        .containsExactlyElementsOf(((RowType) column.getType()).getFields().stream()
                                .map(field -> field.getName().orElseThrow())
                                .toList()));
    }

    @Test
    public void testOpenApi31NullableTypesMatchOpenApi30()
    {
        List<OpenApiColumn> columns30 = parseSpec(nullableTypesSpec("3.0.3", "type: integer, nullable: true", "type: object, nullable: true")).getTables().get("points");
        List<OpenApiColumn> columns31 = parseSpec(nullableTypesSpec("3.1.0", "type: [integer, \"null\"]", "type: [object, \"null\"]")).getTables().get("points");

        Assertions.assertThat(columns30)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("id", BIGINT, false),
                        Assertions.tuple("count", BIGINT, true),
                        Assertions.tuple("point", RowType.from(List.of(RowType.field("x", DOUBLE))), true));
        Assertions.assertThat(columns31)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                .containsExactlyElementsOf(columns30.stream()
                        .map(column -> Assertions.tuple(column.getName(), column.getType(), column.getMetadata().isNullable()))
                        .toList());
    }

    @Test
    public void testOpenApi31Documents()
    {
        String specContents =
                """
                openapi: 3.1.0
                jsonSchemaDialect: https://spec.openapis.org/oas/3.1/dialect/base
                info:
                  title: test
                  version: 1.0
                webhooks:
                  newEvent:
                    post:
                      requestBody:
                        content:
                          application/json:
                            schema:
                              $ref: '#/components/schemas/Event'
                      responses:
                        "200":
                          description: OK
                paths:
                  /events:
                    $ref: '#/components/pathItems/Events'
                components:
                  pathItems:
                    Events:
                      get:
                        responses:
                          "200":
                            description: Events
                            content:
                              application/json:
                                schema:
                                  type: array
                                  items:
                                    $ref: '#/components/schemas/Event'
                  schemas:
                    Event:
                      type: object
                      $defs:
                        Point:
                          type: object
                          properties:
                            x:
                              type: integer
                      properties:
                        value:
                          type: [integer, string]
                        note:
                          type: [integer, string, "null"]
                        point:
                          $ref: '#/components/schemas/Event/$defs/Point'
                        actor:
                          $ref: '#/components/schemas/Actor'
                          description: Who sent the event
                        image:
                          type: string
                          contentMediaType: image/png
                          contentEncoding: base64
                          examples: [aGk=]
                    Actor:
                      type: object
                      properties:
                        login:
                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        // webhooks are requests sent by the API, so they don't have tables
        Assertions.assertThat(spec.getTables()).containsOnlyKeys("events");
        List<OpenApiColumn> columns = spec.getTables().get("events");
        Assertions.assertThat(columns)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable(), column -> column.getMetadata().getComment().orElse(null))
                .containsExactly(
                        // several types are a union, which holds the raw JSON value
                        Assertions.tuple("value", VARCHAR, true, null),
                        Assertions.tuple("note", VARCHAR, true, null),
                        Assertions.tuple("point", RowType.from(List.of(RowType.field("x", BIGINT))), true, null),
                        // keywords next to a reference are kept
                        Assertions.tuple("actor", RowType.from(List.of(RowType.field("login", VARCHAR))), true, "Who sent the event"),
                        Assertions.tuple("image", VARCHAR, true, null));
        Assertions.assertThat(columns)
                .filteredOn(column -> JsonTrinoConverter.isJsonText(column.getSourceType()))
                .extracting(OpenApiColumn::getName)
                .containsExactly("value", "note");
    }

    private static String nullableTypesSpec(String version, String nullableInteger, String nullableObject)
    {
        // all properties are required, so only the nullable ones map to nullable columns
        return """
               openapi: %s
               info:
                 title: test
                 version: 1.0
               paths:
                 /points:
                   get:
                     responses:
                       "200":
                         description: Points
                         content:
                           application/json:
                             schema:
                               type: object
                               required:
                                 - id
                                 - count
                                 - point
                               properties:
                                 id:
                                   type: integer
                                 count: {%s}
                                 point: {%s, properties: {x: {type: number, format: double}}}
               """.formatted(version, nullableInteger, nullableObject);
    }

    private static String typesSpec(String version)
    {
        return """
               openapi: %s
               info:
                 title: test
                 version: 1.0
               paths:
                 /types:
                   get:
                     responses:
                       "200":
                         description: Types
                         content:
                           application/json:
                             schema:
                               type: array
                               items:
                                 type: object
                                 properties:
                                   integer:
                                     type: integer
                                   int32:
                                     type: integer
                                     format: int32
                                   int64:
                                     type: integer
                                     format: int64
                                   uint32:
                                     type: integer
                                     format: uint32
                                   uint64:
                                     type: integer
                                     format: uint64
                                   number:
                                     type: number
                                   float:
                                     type: number
                                     format: float
                                   double:
                                     type: number
                                     format: double
                                   boolean:
                                     type: boolean
                                   string:
                                     type: string
                                   date:
                                     type: string
                                     format: date
                                   date_time:
                                     type: string
                                     format: date-time
                                   integers:
                                     type: array
                                     items:
                                       type: integer
                                       format: int64
                                   object:
                                     type: object
                                     properties:
                                       int64:
                                         type: integer
                                         format: int64
                                       boolean:
                                         type: boolean
                                       float:
                                         type: number
                                         format: float
                                   objects:
                                     type: array
                                     items:
                                       type: object
                                       properties:
                                         int64:
                                           type: integer
                                           format: int64
                                         boolean:
                                           type: boolean
                                         float:
                                           type: number
                                           format: float
                                   map:
                                     type: object
                                     additionalProperties:
                                       type: number
                                       format: double
                                   empty_object:
                                     type: object
                                   open_object:
                                     type: object
                                     properties:
                                       name:
                                         type: string
                                     additionalProperties: true
                                   closed_object:
                                     type: object
                                     properties:
                                       name:
                                         type: string
                                     additionalProperties: false
                                   dimensions:
                                     $ref: '#/components/schemas/Dimensions'
               components:
                 schemas:
                   Dimensions:
                     type: object
                     properties:
                       width:
                         type: number
                         format: double
                       height:
                         type: number
                         format: double
               """.formatted(version);
    }

    private static String resultsPathSpec(String resultsSchema)
    {
        return """
               openapi: 3.0.0
               info:
                 title: test
                 version: 1.0
               paths:
                 /items:
                   get:
                     x-trino:
                       resultsPath: $response.body#/data/results
                     responses:
                       "200":
                         description: Items
                         content:
                           application/json:
                             schema:
                               type: object
                               properties:
                                 data:
                                   type: object
                                   properties:
                                     results:
               %s
               """.formatted(resultsSchema.indent(24).stripTrailing());
    }

    private static String itemsSpec(String components)
    {
        // a non-standard type makes the spec look it up as a named schema in components
        return """
               openapi: 3.0.0
               info:
                 title: test
                 version: 1.0
               paths:
                 /items:
                   get:
                     responses:
                       "200":
                         description: Items
                         content:
                           application/json:
                             schema:
                               type: array
                               items:
                                 type: object
                                 properties:
                                   name:
                                     type: string
                                   custom:
                                     type: custom
               %s
               """.formatted(components);
    }

    private static void assertItemsTable(OpenApiSpec spec)
    {
        Assertions.assertThat(spec.getTables().get("items"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("name", VARCHAR),
                        Assertions.tuple("custom", VARCHAR));
    }

    @Test
    public void testPathItemParameters()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items/{id}:
                    parameters:
                    - in: path
                      name: id
                      required: true
                      schema:
                        type: string
                    - in: query
                      name: filter
                      schema:
                        type: string
                    get:
                      parameters:
                      - in: query
                        name: filter
                        required: true
                        schema:
                          type: string
                      - in: cookie
                        name: session
                        schema:
                          type: string
                      - in: query
                        name: tags
                        style: pipeDelimited
                        explode: false
                        schema:
                          type: array
                          items:
                            type: string
                      responses:
                        "200":
                          description: Item
                          content:
                            application/json:
                              schema:
                                $ref: '#/components/schemas/Item'
                components:
                  schemas:
                    Item:
                      type: object
                      properties:
                        name:
                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        HttpPath httpPath = new HttpPath(PathItem.HttpMethod.GET, "/items/{id}");
        Assertions.assertThat(spec.getTables().get("items"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getRequiresPredicate, OpenApiColumn::getOptionalPredicate, OpenApiColumn::getParameterStyles)
                .containsExactly(
                        Assertions.tuple("name", Map.of(), Map.of(), Map.of()),
                        Assertions.tuple("id", Map.of(httpPath, ParameterLocation.PATH), Map.of(), Map.of()),
                        Assertions.tuple("filter", Map.of(httpPath, ParameterLocation.QUERY), Map.of(), Map.of()),
                        Assertions.tuple("session", Map.of(), Map.of(httpPath, ParameterLocation.COOKIE), Map.of()),
                        Assertions.tuple("tags", Map.of(), Map.of(httpPath, ParameterLocation.QUERY), Map.of(httpPath, new ParameterStyle(Parameter.StyleEnum.PIPEDELIMITED, false))));
    }

    @Test
    public void testParameterStyles()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items/{id}:
                    get:
                      parameters:
                      - in: path
                        name: id
                        required: true
                        style: matrix
                        explode: true
                        schema:
                          type: array
                          items:
                            type: string
                      - in: query
                        name: filter
                        allowReserved: true
                        schema:
                          type: string
                      - in: query
                        name: color
                        style: deepObject
                        explode: true
                        schema:
                          type: object
                          properties:
                            r:
                              type: integer
                      - in: header
                        name: tag
                        allowReserved: true
                        schema:
                          type: string
                      responses:
                        "200":
                          description: Item
                          content:
                            application/json:
                              schema:
                                $ref: '#/components/schemas/Item'
                components:
                  schemas:
                    Item:
                      type: object
                      properties:
                        name:
                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        HttpPath httpPath = new HttpPath(PathItem.HttpMethod.GET, "/items/{id}");
        Assertions.assertThat(spec.getTables().get("items"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getParameterStyles)
                .containsExactly(
                        Assertions.tuple("name", Map.of()),
                        Assertions.tuple("id", Map.of(httpPath, new ParameterStyle(Parameter.StyleEnum.MATRIX, true))),
                        Assertions.tuple("filter", Map.of(httpPath, new ParameterStyle(Parameter.StyleEnum.FORM, true, true))),
                        Assertions.tuple("color", Map.of(httpPath, new ParameterStyle(Parameter.StyleEnum.DEEPOBJECT, true))),
                        Assertions.tuple("tag", Map.of()));
    }

    @Test
    public void testContentParametersAreIgnored()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: filter
                        content:
                          application/json:
                            schema:
                              type: object
                              properties:
                                name:
                                  type: string
                      - in: query
                        name: limit
                        schema:
                          type: integer
                      responses:
                        "200":
                          description: Item
                          content:
                            application/json:
                              schema:
                                $ref: '#/components/schemas/Item'
                components:
                  schemas:
                    Item:
                      type: object
                      properties:
                        name:
                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().get("items"))
                .extracting(OpenApiColumn::getName)
                .containsExactly("name", "limit");
    }

    @Test
    public void testPaginationExtensions()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: page
                        schema:
                          type: integer
                      - in: query
                        name: size
                        schema:
                          type: integer
                      x-trino:
                        pageParam: page
                        limitParam: size
                        resultsPath: $response.body#/results
                        totalResultsPath: $response.body#/total
                        totalPagesPath: $response.body#/pages
                        hasMorePath: $response.body#/has_more
                        maxPages: 10
                        maxResults: 1000
                        splitStrategy: off
                        strideSplits: 4
                        probeLimit: 0
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  results:
                                    type: array
                                    items:
                                      type: object
                                      properties:
                                        name:
                                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, "items")))
                .containsExactly(Map.entry(
                        new HttpPath(PathItem.HttpMethod.GET, "/items"),
                        Pagination.builder()
                                .setLimitParam(Optional.of("size"))
                                .setTotalResultsPath(Optional.of(new ResponsePath.Body(JsonPointer.compile("/total"))))
                                .setTotalPagesPath(Optional.of(new ResponsePath.Body(JsonPointer.compile("/pages"))))
                                .setHasMorePath(Optional.of(new ResponsePath.Body(JsonPointer.compile("/has_more"))))
                                .setMaxPages(OptionalInt.of(10))
                                .setMaxResults(OptionalLong.of(1000))
                                .setSplitStrategy(Optional.of(SplitStrategy.OFF))
                                .setStrideSplits(OptionalInt.of(4))
                                .setProbeLimit(Optional.of(new ProbeLimit(OptionalInt.of(0))))
                                .build()));
        Assertions.assertThat(spec.getResultsPointers(schemaTableName(SCHEMA_NAME, "items")))
                .containsExactly(Map.entry(new HttpPath(PathItem.HttpMethod.GET, "/items"), JsonPointer.compile("/results")));
        // without errorPath, error messages must not include the response body
        Assertions.assertThat(spec.getErrorPointers(schemaTableName(SCHEMA_NAME, "items"))).isEmpty();
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("maxPages: 10", "lastPagePath: last")))
                .isInstanceOf(TrinoException.class)
                .hasMessage("lastPagePath can't be used with totalPagesPath");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("maxPages: 10", "pageStart: 0.5")))
                .isInstanceOf(TrinoException.class)
                .hasMessage("pageStart must be 0 or 1");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("pageParam: page", "pageStart: 0")))
                .isInstanceOf(TrinoException.class)
                .hasMessage("pageStart requires pageParam");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("maxPages: 10", "maxPages: many")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of maxPages: many");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("maxPages: 10", "maxPages: 0")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("maxPages must be positive");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("maxResults: 1000", "maxResults: many")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of maxResults: many");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("maxResults: 1000", "maxResults: 0")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("maxResults must be positive");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("splitStrategy: off", "splitStrategy: sometimes")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of splitStrategy: 'sometimes', must be one of: probe, stride, off");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("strideSplits: 4", "strideSplits: 0")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("strideSplits must be positive");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("probeLimit: 0", "probeLimit: some")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of probeLimit: some");
        Assertions.assertThat(parseSpec(specContents.replace("probeLimit: 0", "probeLimit: none")).getPaginations(schemaTableName(SCHEMA_NAME, "items")).values())
                .extracting(Pagination::probeLimit)
                .containsExactly(Optional.of(ProbeLimit.NONE));
    }

    @Test
    public void testCursorPaginationExtension()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: cursor
                        schema:
                          type: string
                      x-trino:
                        cursorParam: cursor
                        nextCursorPath: $response.body#/next_cursor
                        resultsPath: $response.body#/results
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  next_cursor:
                                    type: string
                                  results:
                                    type: array
                                    items:
                                      type: object
                                      properties:
                                        name:
                                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, "items")))
                .containsExactly(Map.entry(
                        new HttpPath(PathItem.HttpMethod.GET, "/items"),
                        Pagination.builder()
                                .setCursorParam(Optional.of("cursor"))
                                .setNextCursorPath(Optional.of(new ResponsePath.Body(JsonPointer.compile("/next_cursor"))))
                                .build()));
        // the cursor is a parameter, so it's hidden, like the page number
        Assertions.assertThat(spec.getTables().get("items"))
                .filteredOn(column -> column.getName().equals("cursor"))
                .extracting(column -> column.getMetadata().isHidden())
                .containsExactly(true);
        Assertions.assertThat(parseSpec(specContents.replace("type: string\n      x-trino", "type: integer\n      x-trino")).getPaginations(schemaTableName(SCHEMA_NAME, "items")).values())
                .extracting(Pagination::cursorParam)
                .containsExactly(Optional.of("cursor"));
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("nextCursorPath: $response.body#/next_cursor", "")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("nextCursorPath or nextPageLinkHeader is required with cursorParam");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("cursorParam: cursor", "")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("cursorParam is required with nextCursorPath");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("cursorParam: cursor", "cursorParam: after")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of cursorParam of GET /items: after, the operation has no such parameter");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("type: string\n      x-trino", "type: boolean\n      x-trino")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of cursorParam of GET /items: cursor, the parameter must be a string or an integer, not boolean");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("cursorParam: cursor", "cursorParam: cursor\n        pageParam: cursor")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid x-trino extension of GET /items: cursorParam can't be used with pageParam");
    }

    @Test
    public void testOffsetPaginationExtension()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: offset
                        schema:
                          type: integer
                      - in: query
                        name: limit
                        schema:
                          type: integer
                      x-trino:
                        offsetParam: offset
                        limitParam: limit
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    name:
                                      type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, "items")))
                .containsExactly(Map.entry(
                        new HttpPath(PathItem.HttpMethod.GET, "/items"),
                        Pagination.builder()
                                .setOffsetParam(Optional.of("offset"))
                                .setLimitParam(Optional.of("limit"))
                                .build()));
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("offsetParam: offset", "offsetParam: skip")))
                .hasMessage("Invalid value of offsetParam of GET /items: skip, the operation has no such parameter");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("type: integer\n      - in: query", "type: string\n      - in: query")))
                .hasMessage("Invalid value of offsetParam of GET /items: offset, the parameter must be an integer, not varchar");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("offsetParam: offset", "offsetParam: offset\n        pageParam: limit")))
                .hasMessage("Invalid x-trino extension of GET /items: offsetParam can't be used with pageParam");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("offsetParam: offset", "offsetParam: offset\n        nextPageLinkHeader: true")))
                .hasMessage("offsetParam can't be used with cursorParam or nextPageLinkHeader");
    }

    @Test
    public void testHeaderPaginationExtension()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: cursor
                        schema:
                          type: string
                      x-trino:
                        cursorParam: cursor
                        nextCursorPath: $response.header#X-Next-Cursor
                        totalResultsPath: $response.header#X-Total-Count
                        hasMorePath: $response.header#X-Has-More
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    name:
                                      type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, "items")))
                .containsExactly(Map.entry(
                        new HttpPath(PathItem.HttpMethod.GET, "/items"),
                        Pagination.builder()
                                .setCursorParam(Optional.of("cursor"))
                                .setNextCursorPath(Optional.of(new ResponsePath.Header("X-Next-Cursor")))
                                .setTotalResultsPath(Optional.of(new ResponsePath.Header("X-Total-Count")))
                                .setHasMorePath(Optional.of(new ResponsePath.Header("X-Has-More")))
                                .build()));
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("$response.header#X-Total-Count", "$response.header#X Total")))
                .hasMessage("Invalid value of totalResultsPath: $response.header#X Total, the header name must not be empty or contain spaces or separators");

        // the cursor can also be read from the query of the link to the next page
        String linkSpec = specContents.replace("nextCursorPath: $response.header#X-Next-Cursor", "nextPageLinkHeader: true");
        Assertions.assertThat(parseSpec(linkSpec).getPaginations(schemaTableName(SCHEMA_NAME, "items")).values())
                .extracting(Pagination::cursorParam, Pagination::nextPageLinkHeader)
                .containsExactly(Assertions.tuple(Optional.of("cursor"), true));
        Assertions.assertThat(parseSpec(linkSpec.replace("cursorParam: cursor", "")).getPaginations(schemaTableName(SCHEMA_NAME, "items")).values())
                .extracting(Pagination::cursorParam, Pagination::nextPageLinkHeader)
                .containsExactly(Assertions.tuple(Optional.empty(), true));
        Assertions.assertThatThrownBy(() -> parseSpec(linkSpec.replace("nextPageLinkHeader: true", "nextPageLinkHeader: true\n        nextCursorPath: $response.header#X-Next-Cursor")))
                .hasMessage("nextCursorPath can't be used with nextPageLinkHeader");
        Assertions.assertThatThrownBy(() -> parseSpec(linkSpec.replace("nextPageLinkHeader: true", "nextPageLinkHeader: maybe")))
                .hasMessage("nextPageLinkHeader must be true or false, got maybe");
        Assertions.assertThatThrownBy(() -> parseSpec(linkSpec.replace("cursorParam: cursor", "pageParam: cursor")))
                .hasMessage("Invalid x-trino extension of GET /items: nextPageLinkHeader can't be used with pageParam");
    }

    @Test
    public void testSortingExtension()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: page
                        schema:
                          type: integer
                      - in: query
                        name: sort
                        schema:
                          type: string
                      - in: query
                        name: direction
                        schema:
                          type: string
                      x-trino:
                        pageParam: page
                        sortParam: sort
                        sortValues:
                          updated_at: updated
                          name:
                            value: title
                            binaryOrder: true
                        directionParam: direction
                        ascendingValue: asc
                        descendingValue: desc
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    updated_at:
                                      type: string
                                      format: date-time
                                    name:
                                      type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, "items")))
                .containsExactly(Map.entry(
                        new HttpPath(PathItem.HttpMethod.GET, "/items"),
                        Pagination.builder()
                                .setSorting(Optional.of(Sorting.builder()
                                        .setSortParam("sort")
                                        .setSortValues(Map.of(
                                                "updated_at", Sorting.SortField.ofValue("updated"),
                                                "name", Sorting.SortField.builder()
                                                        .setValue("title")
                                                        .setBinaryOrder(true)
                                                        .build()))
                                        .setDirectionParam("direction")
                                        .setAscendingValue("asc")
                                        .setDescendingValue("desc")
                                        .build()))
                                .build()));
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("directionParam: direction", "")))
                .hasMessage("directionParam is required with ascendingValue and descendingValue");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("descendingValue: desc", "")))
                .hasMessage("descendingValue is required with directionParam");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("value: title", "")))
                .hasMessage("Invalid value of sortValues for name: value is required");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("binaryOrder: true", "binaryOrder: yes please")))
                .hasMessage("binaryOrder must be true or false, got yes please");
    }

    @Test
    public void testSingleParamAndMultiColumnSortingExtension()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: page
                        schema:
                          type: integer
                      - in: query
                        name: sort
                        schema:
                          type: string
                      x-trino:
                        pageParam: page
                        sortParam: sort
                        sortSeparator: ","
                        nullsOrder: last
                        sortValues:
                          attributes.timestamp:
                            ascendingValue: timestamp
                            descendingValue: -timestamp
                          name:
                            ascendingValue: name
                            descendingValue: -name
                            binaryOrder: true
                            nullsOrder: first
                          priority:
                            descendingValue: -priority
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    attributes:
                                      type: object
                                      properties:
                                        timestamp:
                                          type: string
                                          format: date-time
                                    name:
                                      type: string
                                    priority:
                                      type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getPaginations(schemaTableName(SCHEMA_NAME, "items")))
                .containsExactly(Map.entry(
                        new HttpPath(PathItem.HttpMethod.GET, "/items"),
                        Pagination.builder()
                                .setSorting(Optional.of(Sorting.builder()
                                        .setSortParam("sort")
                                        .setSortSeparator(",")
                                        .setNullsOrder(Sorting.NullsOrder.LAST)
                                        .setSortValues(Map.of(
                                                "attributes.timestamp", Sorting.SortField.builder()
                                                        .setAscendingValue("timestamp")
                                                        .setDescendingValue("-timestamp")
                                                        .build(),
                                                "name", Sorting.SortField.builder()
                                                        .setAscendingValue("name")
                                                        .setDescendingValue("-name")
                                                        .setBinaryOrder(true)
                                                        .setNullsOrder(Sorting.NullsOrder.FIRST)
                                                        .build(),
                                                "priority", Sorting.SortField.builder()
                                                        .setDescendingValue("-priority")
                                                        .build()))
                                        .build()))
                                .build()));

        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("nullsOrder: last", "nullsOrder: middle")))
                .hasMessage("Invalid value of nullsOrder: 'middle', must be one of: first, last, smallest, largest");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("sortSeparator: \",\"", "sortSeparator: \"\"")))
                .hasMessage("sortSeparator must not be empty");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("descendingValue: -priority", "value: priority")))
                .hasMessage("Invalid value of sortValues for priority: value requires directionParam");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("descendingValue: -priority", "binaryOrder: true")))
                .hasMessage("Invalid value of sortValues for priority: ascendingValue or descendingValue is required");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("descendingValue: -priority", "value: priority\n            descendingValue: -priority")))
                .hasMessage("Invalid value of sortValues for priority: value can't be used with ascendingValue or descendingValue");
    }

    @Test
    public void testRangeFilterExtensions()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /changes:
                    get:
                      parameters:
                      - in: query
                        name: since
                        schema:
                          type: string
                          format: date-time
                      - in: query
                        name: until
                        schema:
                          type: string
                          format: date-time
                      - in: query
                        name: limit
                        schema:
                          type: integer
                      x-trino:
                        rangeFilters:
                          updated_at:
                            lowerParam: since
                            lowerInclusive: true
                            upperParam: until
                            upperInclusive: false
                            exact: true
                      responses:
                        "200":
                          description: Changes
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    id:
                                      type: integer
                                    updated_at:
                                      type: string
                                      format: date-time
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Map<String, OpenApiColumn> columns = spec.getTables().get("changes").stream()
                .collect(toImmutableMap(OpenApiColumn::getName, identity()));
        Assertions.assertThat(columns.get("updated_at").getRangeFilters())
                .containsExactly(Map.entry(
                        new HttpPath(PathItem.HttpMethod.GET, "/changes"),
                        new RangeFilter(Optional.of(new RangeFilter.Bound("since", true)), Optional.of(new RangeFilter.Bound("until", false)), true)));
        // bound parameters are still visible, so they can be filtered on directly
        Assertions.assertThat(columns.get("since").getMetadata().isHidden()).isFalse();
        Assertions.assertThat(columns.get("since").getRangeFilters()).isEmpty();
        Assertions.assertThat(parseSpec(specContents.replace("exact: true", "exact: \"false\"")).getTables().get("changes").stream()
                        .filter(column -> column.getName().equals("updated_at"))
                        .flatMap(column -> column.getRangeFilters().values().stream())
                        .map(RangeFilter::exact))
                .containsExactly(false);

        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("updated_at:\n            lowerParam", "created_at:\n            lowerParam")))
                .hasMessage("Invalid value of rangeFilters: created_at is not a response field of GET /changes");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("upperParam: until", "upperParam: before")))
                .hasMessage("Invalid value of rangeFilters: before is not a query, header, cookie, or body parameter of GET /changes");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("upperParam: until", "upperParam: limit")))
                .hasMessage("Invalid value of rangeFilters: parameter limit has type bigint, but field updated_at has type timestamp(3)");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("upperParam: until", "upperParam: since")))
                .hasMessage("Invalid value of rangeFilters: parameter since is used more than once in GET /changes");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("            lowerInclusive: true\n", "")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of rangeFilters for updated_at: lowerInclusive is required with lowerParam");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("exact: true", "exact: yes please")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of rangeFilters for updated_at: exact must be true or false, got yes please");
    }

    @Test
    public void testParameterDefaultsExtension()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: page
                        schema:
                          type: integer
                      - in: query
                        name: per_page
                        schema:
                          type: integer
                          default: 30
                          minimum: 1
                          maximum: 100
                      - in: query
                        name: state
                        schema:
                          type: string
                          enum: [open, closed, all]
                      - in: header
                        name: x-archived
                        schema:
                          type: boolean
                      - in: query
                        name: since
                        schema:
                          type: string
                          format: date-time
                      - in: query
                        name: owner
                        required: true
                        schema:
                          type: string
                      x-trino:
                        pageParam: page
                        limitParam: per_page
                        parameterDefaults:
                          per_page: 100
                          state: all
                          x-archived: false
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    state:
                                      type: string
                  /items/{id}:
                    get:
                      parameters:
                      - in: path
                        name: id
                        required: true
                        schema:
                          type: integer
                      - in: query
                        name: state
                        schema:
                          type: string
                      responses:
                        "200":
                          description: Item
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  state:
                                    type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        HttpPath listPath = new HttpPath(PathItem.HttpMethod.GET, "/items");
        Map<String, OpenApiColumn> columns = spec.getTables().get("items").stream()
                .collect(toImmutableMap(OpenApiColumn::getName, identity()));
        Assertions.assertThat(columns.get("per_page").getParameterDefaults()).containsExactly(Map.entry(listPath, 100L));
        // the parameter is also a response field, and getting a single item doesn't have a default
        Assertions.assertThat(columns.get("state").getParameterDefaults()).containsExactly(Map.entry(listPath, utf8Slice("all")));
        Assertions.assertThat(columns.get("x_archived").getParameterDefaults()).containsExactly(Map.entry(listPath, false));
        // the default of the schema is not changed, because it's what the server uses when the parameter is not sent
        Assertions.assertThat(columns.get("per_page").getSourceType().getDefault()).isEqualTo(30);

        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("per_page: 100", "per_page: 101")))
                .hasMessage("Invalid value of parameterDefaults: 101 for parameter per_page of GET /items is greater than its maximum 100");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("per_page: 100", "per_page: 0")))
                .hasMessage("Invalid value of parameterDefaults: 0 for parameter per_page of GET /items is less than its minimum 1");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("per_page: 100", "per_page: \"100\"")))
                .hasMessage("Invalid value of parameterDefaults: 100 for parameter per_page of GET /items doesn't have type bigint");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("state: all", "state: any")))
                .hasMessage("Invalid value of parameterDefaults: any for parameter state of GET /items is not one of [open, closed, all]");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("state: all", "states: all")))
                .hasMessage("Invalid value of parameterDefaults: states is not an optional query, header, or cookie parameter of GET /items");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("state: all", "owner: me")))
                .hasMessage("Invalid value of parameterDefaults: owner is not an optional query, header, or cookie parameter of GET /items");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("state: all", "page: 2")))
                .hasMessage("Invalid value of parameterDefaults: page is the page number parameter of GET /items");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("state: all", "since: \"2024-01-01T00:00:00Z\"")))
                .hasMessage("Invalid value of parameterDefaults: parameter since of GET /items has type timestamp(3), but only string, integer, and boolean parameters can have defaults");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace(
                        """
                                parameterDefaults:
                                  per_page: 100
                                  state: all
                                  x-archived: false
                        """,
                        """
                                parameterDefaults: all
                        """)))
                .hasMessage("Invalid value of parameterDefaults: expected an object with parameter names as keys");
    }

    @Test
    public void testParameterDefaultsWithExclusiveBounds()
    {
        String bounds31 = "exclusiveMinimum: 0, exclusiveMaximum: 101";
        String bounds30 = "minimum: 0, exclusiveMinimum: true, maximum: 101, exclusiveMaximum: true";
        for (String version : List.of("3.1.0", "3.0.3")) {
            String bounds = version.equals("3.1.0") ? bounds31 : bounds30;
            Assertions.assertThat(parseSpec(exclusiveBoundsSpec(version, bounds, 100)).getTables().get("items"))
                    .filteredOn(column -> column.getName().equals("per_page"))
                    .extracting(OpenApiColumn::getParameterDefaults)
                    .containsExactly(Map.of(new HttpPath(PathItem.HttpMethod.GET, "/items"), 100L));
            Assertions.assertThatThrownBy(() -> parseSpec(exclusiveBoundsSpec(version, bounds, 101)))
                    .hasMessage("Invalid value of parameterDefaults: 101 for parameter per_page of GET /items is not less than its exclusive maximum 101");
            Assertions.assertThatThrownBy(() -> parseSpec(exclusiveBoundsSpec(version, bounds, 0)))
                    .hasMessage("Invalid value of parameterDefaults: 0 for parameter per_page of GET /items is not greater than its exclusive minimum 0");
        }
    }

    @Test
    public void testParameterDefaultsWithConst()
    {
        String specContents =
                """
                openapi: 3.1.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      parameters:
                      - in: query
                        name: mode
                        schema:
                          const: fast
                      - in: query
                        name: state
                        schema:
                          anyOf:
                          - const: open
                          - const: closed
                      x-trino:
                        parameterDefaults:
                          mode: fast
                          state: closed
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    name:
                                      type: string
                """;
        HttpPath listPath = new HttpPath(PathItem.HttpMethod.GET, "/items");
        Map<String, OpenApiColumn> columns = parseSpec(specContents).getTables().get("items").stream()
                .collect(toImmutableMap(OpenApiColumn::getName, identity()));
        Assertions.assertThat(columns.get("mode").getParameterDefaults()).containsExactly(Map.entry(listPath, utf8Slice("fast")));
        Assertions.assertThat(columns.get("state").getParameterDefaults()).containsExactly(Map.entry(listPath, utf8Slice("closed")));

        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("mode: fast", "mode: slow")))
                .hasMessage("Invalid value of parameterDefaults: slow for parameter mode of GET /items is not one of [fast]");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("state: closed", "state: all")))
                .hasMessage("Invalid value of parameterDefaults: all for parameter state of GET /items is not one of [open, closed]");
    }

    private static String exclusiveBoundsSpec(String version, String bounds, int perPage)
    {
        return """
               openapi: %s
               info:
                 title: test
                 version: 1.0
               paths:
                 /items:
                   get:
                     parameters:
                     - in: query
                       name: per_page
                       schema: {type: integer, %s}
                     x-trino:
                       parameterDefaults:
                         per_page: %d
                     responses:
                       "200":
                         description: Items
                         content:
                           application/json:
                             schema:
                               type: array
                               items:
                                 type: object
                                 properties:
                                   name:
                                     type: string
               """.formatted(version, bounds, perPage);
    }

    @Test
    public void testParameterFieldExtension()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /pets:
                    get:
                      parameters:
                      - in: query
                        name: status
                        schema:
                          type: string
                      responses:
                        "200":
                          description: Pets
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  $ref: "#/components/schemas/Pet"
                  /pets/{petId}:
                    get:
                      parameters:
                      - in: path
                        name: petId
                        required: true
                        schema:
                          type: integer
                        x-trino:
                          field: id
                      responses:
                        "200":
                          description: Pet
                          content:
                            application/json:
                              schema:
                                $ref: "#/components/schemas/Pet"
                    delete:
                      parameters:
                      - in: path
                        name: petId
                        required: true
                        schema:
                          type: integer
                        x-trino:
                          field: id
                      responses:
                        "204":
                          description: Deleted
                components:
                  schemas:
                    Pet:
                      type: object
                      properties:
                        id:
                          type: integer
                        name:
                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        HttpPath getPet = new HttpPath(PathItem.HttpMethod.GET, "/pets/{petId}");
        HttpPath deletePet = new HttpPath(PathItem.HttpMethod.DELETE, "/pets/{petId}");
        List<OpenApiColumn> columns = spec.getTables().get("pets");
        Assertions.assertThat(columns)
                .extracting(OpenApiColumn::getName)
                .containsExactly(ROW_ID, "id", "name", "status");
        OpenApiColumn idColumn = columns.stream()
                .filter(column -> column.getName().equals("id"))
                .collect(onlyElement());
        Assertions.assertThat(idColumn.getType()).isEqualTo(BIGINT);
        Assertions.assertThat(idColumn.isRequestOnly()).isFalse();
        Assertions.assertThat(idColumn.getRequiresPredicate()).containsOnly(
                Map.entry(getPet, ParameterLocation.PATH),
                Map.entry(deletePet, ParameterLocation.PATH));
        Assertions.assertThat(idColumn.getParameterName(getPet)).isEqualTo("petId");
        Assertions.assertThat(idColumn.getParameterName(deletePet)).isEqualTo("petId");

        // a link declared in the parameters of the path applies to all of its operations
        String pathParametersSpec = specContents
                .replace(
                        """
                            delete:
                              parameters:
                              - in: path
                                name: petId
                                required: true
                                schema:
                                  type: integer
                                x-trino:
                                  field: id
                        """,
                        """
                            delete:
                        """)
                .replace(
                        """
                          /pets/{petId}:
                            get:
                              parameters:
                        """,
                        """
                          /pets/{petId}:
                            parameters:
                        """)
                .replace(
                        """
                                  field: id
                              responses:
                                "200":
                                  description: Pet
                        """,
                        """
                                  field: id
                            get:
                              responses:
                                "200":
                                  description: Pet
                        """);
        Assertions.assertThat(parseSpec(pathParametersSpec).getTables().get("pets"))
                .filteredOn(column -> column.getName().equals("id"))
                .extracting(OpenApiColumn::getRequiresPredicate)
                .containsExactly(Map.of(getPet, ParameterLocation.PATH, deletePet, ParameterLocation.PATH));

        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("field: id", "field: pet_id")))
                .hasMessage("Invalid value of field in the x-trino extension of parameter petId of GET /pets/{petId}: pet_id is not a response field of table pets");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace(
                        """
                                id:
                                  type: integer
                        """,
                        """
                                id:
                                  type: string
                        """)))
                .hasMessage("Invalid value of field in the x-trino extension of parameter petId of DELETE /pets/{petId}: the parameter has type bigint, but field id has type varchar");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace(
                        """
                                x-trino:
                                  field: id
                              responses:
                                "204":
                        """,
                        """
                              responses:
                                "204":
                        """)))
                .hasMessage("Parameter petId of GET /pets/{petId} is linked to field id in the x-trino extension, but not in DELETE /pets/{petId}, so set the same field in all operations of the path, or in the parameters of the path");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace(
                        """
                                name: status
                                schema:
                                  type: string
                        """,
                        """
                                name: status
                                schema:
                                  type: string
                                x-trino:
                                  field: name
                        """)))
                .hasMessage("Invalid value of field in the x-trino extension of parameter status of GET /pets: only path parameters can be linked to a response field");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("field: id", "fields: id")))
                .hasMessage("Invalid property of the x-trino extension of parameter petId of GET /pets/{petId}: fields, must be: field");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("field: id", "field: ''")))
                .hasMessage("Invalid value of field in the x-trino extension of parameter petId of GET /pets/{petId}: expected the name of a response field");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("x-trino:\n          field: id", "x-trino: id")))
                .hasMessage("Invalid value of the x-trino extension of parameter petId of GET /pets/{petId}: expected an object");
    }

    @Test
    public void testRateLimitExtension()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                x-trino:
                  rateLimitResetHeader: x-ratelimit-reset
                  rateLimitResetFormat: epochSeconds
                  rateLimitRemainingHeader: x-ratelimit-remaining
                paths: {}
                """;

        Assertions.assertThat(parseSpec(specContents).getRateLimitHeaders())
                .contains(new RateLimitHeaders("x-ratelimit-reset", RateLimitHeaders.ResetFormat.EPOCH_SECONDS, Optional.of("x-ratelimit-remaining")));
        Assertions.assertThat(parseSpec(specContents.replace("epochSeconds", "delaySeconds").replace("  rateLimitRemainingHeader: x-ratelimit-remaining\n", "")).getRateLimitHeaders())
                .contains(new RateLimitHeaders("x-ratelimit-reset", RateLimitHeaders.ResetFormat.DELAY_SECONDS, Optional.empty()));
        Assertions.assertThat(parseSpec(specContents.replace("x-trino:", "x-other:")).getRateLimitHeaders()).isEmpty();

        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("epochSeconds", "seconds")))
                .hasMessage("Invalid value of rateLimitResetFormat: seconds, must be one of: epochSeconds, delaySeconds");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("  rateLimitResetFormat: epochSeconds\n", "")))
                .hasMessage("rateLimitResetFormat is required with rateLimitResetHeader");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("  rateLimitResetHeader: x-ratelimit-reset\n", "")))
                .hasMessage("rateLimitResetFormat requires rateLimitResetHeader");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("rateLimitRemainingHeader", "pageParam")))
                .hasMessage("Invalid property of the document-level x-trino extension: pageParam, must be one of: errorPath, rateLimitResetHeader, rateLimitResetFormat, rateLimitRemainingHeader");
    }

    @Test
    public void testDocumentErrorPath()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                x-trino:
                  errorPath: $response.body#/error
                paths:
                  /items:
                    get:
                      x-trino:
                        errorPath: $response.body#/message
                      responses:
                        "200":
                          description: Items
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    id:
                                      type: integer
                  /items/{id}:
                    get:
                      parameters:
                      - in: path
                        name: id
                        required: true
                        schema:
                          type: integer
                      x-trino:
                        resultsPath: $response.body#/item
                      responses:
                        "200":
                          description: Item
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  item:
                                    type: object
                                    properties:
                                      id:
                                        type: integer
                    delete:
                      parameters:
                      - in: path
                        name: id
                        required: true
                        schema:
                          type: integer
                      responses:
                        "204":
                          description: Deleted
                """;

        // operations without their own errorPath, with or without other extension properties, use the one of the document
        Assertions.assertThat(parseSpec(specContents).getErrorPointers(schemaTableName(SCHEMA_NAME, "items")))
                .containsOnly(
                        Map.entry(new HttpPath(PathItem.HttpMethod.GET, "/items"), JsonPointer.compile("/message")),
                        Map.entry(new HttpPath(PathItem.HttpMethod.GET, "/items/{id}"), JsonPointer.compile("/error")),
                        Map.entry(new HttpPath(PathItem.HttpMethod.DELETE, "/items/{id}"), JsonPointer.compile("/error")));
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("$response.body#/error", "$response.body.error")))
                .hasMessage("Invalid value of errorPath: $response.body.error, must point to a field of the response");
    }

    @Test
    public void testPathsWithSameTableName()
    {
        OpenApiSpec spec = parseSpec(
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: '1'
                paths:
                  /a/b:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /a-b:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /a_b_2:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /x:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /x/{a}:
                    get:
                      parameters:
                        - $ref: '#/components/parameters/A'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /x/{b}/{c}:
                    get:
                      parameters:
                        - $ref: '#/components/parameters/B'
                        - $ref: '#/components/parameters/C'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /x_a:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                components:
                  parameters:
                    A:
                      name: a
                      in: path
                      required: true
                      schema:
                        type: string
                    B:
                      name: b
                      in: path
                      required: true
                      schema:
                        type: string
                    C:
                      name: c
                      in: path
                      required: true
                      schema:
                        type: string
                  responses:
                    Ok:
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              id:
                                type: string
                """);

        // tables with the same name get numeric suffixes in the order of their paths, skipping names of other tables
        Assertions.assertThat(spec.getTables().keySet().stream()
                        .collect(toImmutableMap(identity(), table -> spec.getTableHandle(schemaTableName(SCHEMA_NAME, table)).getSelectPaths().stream()
                                .map(HttpPath::path)
                                .toList())))
                .containsExactlyInAnyOrderEntriesOf(Map.of(
                        "a_b", List.of("/a-b"),
                        "a_b_2", List.of("/a_b_2"),
                        "a_b_3", List.of("/a/b"),
                        "x_a", List.of("/x", "/x/{a}"),
                        "x_a_2", List.of("/x_a"),
                        "x_b_c", List.of("/x", "/x/{b}/{c}")));
    }

    @Test
    public void testTrimmedPathPrefixes()
    {
        OpenApiConfig config = new OpenApiConfig()
                .setTrimmedPathPrefixes(List.of("/api/v1", "/api/v2/", "/api/v2/beta"));
        OpenApiSpec spec = parseSpec(
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: '1'
                paths:
                  /api/v1/users:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /api/v1/users/{id}:
                    get:
                      parameters:
                        - $ref: '#/components/parameters/Id'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /api/v2/users:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /api/v2/beta/teams:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /api/v10/teams:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /api/v1/{id}:
                    get:
                      parameters:
                        - $ref: '#/components/parameters/Id'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                components:
                  parameters:
                    Id:
                      name: id
                      in: path
                      required: true
                      schema:
                        type: string
                  responses:
                    Ok:
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              name:
                                type: string
                """,
                new TableMappingOptions(config.getTrimmedPathPrefixes(), false));

        // the longest prefix is trimmed, only at a segment boundary, and paths that end up with the same name get numeric suffixes
        Assertions.assertThat(spec.getTables().keySet().stream()
                        .collect(toImmutableMap(identity(), table -> spec.getTableHandle(schemaTableName(SCHEMA_NAME, table)).getSelectPaths().stream()
                                .map(HttpPath::path)
                                .toList())))
                .containsExactlyInAnyOrderEntriesOf(Map.of(
                        "users", List.of("/api/v1/users", "/api/v1/users/{id}"),
                        "users_2", List.of("/api/v2/users"),
                        "teams", List.of("/api/v2/beta/teams"),
                        "api_v10_teams", List.of("/api/v10/teams"),
                        "api_v1", List.of("/api/v1/{id}")));
    }

    @Test
    public void testTableNameExtension()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: '1'
                paths:
                  /api/users:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /api/users/{id}:
                    get:
                      parameters:
                        - $ref: '#/components/parameters/Id'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                      x-trino:
                        tableName: people
                  /api/accounts:
                    x-trino:
                      tableName: customers
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                    post:
                      requestBody:
                        content:
                          application/json:
                            schema:
                              $ref: '#/components/schemas/Item'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                      x-trino:
                        tableName: 'customers'
                  /api/teams:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                      x-trino:
                        tableName: people
                components:
                  parameters:
                    Id:
                      name: id
                      in: path
                      required: true
                      schema:
                        type: string
                  schemas:
                    Item:
                      type: object
                      properties:
                        name:
                          type: string
                  responses:
                    Ok:
                      description: OK
                      content:
                        application/json:
                          schema:
                            $ref: '#/components/schemas/Item'
                """;
        OpenApiSpec spec = parseSpec(specContents);

        // the name of a path with parameters applies to the table merged with its base path, and names set twice get numeric suffixes
        Assertions.assertThat(spec.getTables().keySet().stream()
                        .collect(toImmutableMap(identity(), table -> spec.getTableHandle(schemaTableName(SCHEMA_NAME, table)).getSelectPaths().stream()
                                .map(HttpPath::path)
                                .toList())))
                .containsExactlyInAnyOrderEntriesOf(Map.of(
                        "customers", List.of("/api/accounts"),
                        "people", List.of("/api/teams"),
                        "people_2", List.of("/api/users", "/api/users/{id}")));

        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("tableName: 'customers'", "tableName: clients")))
                .hasMessage("Invalid value of tableName in /api/accounts: operations of a path are mapped to a single table, but set different names: [clients, customers]");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("tableName: people", "tableName: People")))
                .hasMessage("Invalid value of tableName in /api/users/{id}: People, must be lowercase");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("tableName: customers", "pageParam: page")))
                .hasMessage("Invalid property of the x-trino extension of /api/accounts: pageParam, must be one of: tableName");
    }

    @Test
    public void testTableNameExtensionOfPathMergedIntoSeveralTables()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: '1'
                paths:
                  /users:
                    # x-trino
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /users/{id}:
                    get:
                      parameters:
                        - $ref: '#/components/parameters/Id'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                      x-trino:
                        tableName: people
                  /users/{name}/{id}:
                    get:
                      parameters:
                        - $ref: '#/components/parameters/Name'
                        - $ref: '#/components/parameters/Id'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                components:
                  parameters:
                    Id:
                      name: id
                      in: path
                      required: true
                      schema:
                        type: string
                    Name:
                      name: name
                      in: path
                      required: true
                      schema:
                        type: string
                  responses:
                    Ok:
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              id:
                                type: string
                """;

        Assertions.assertThat(parseSpec(specContents).getTables().keySet())
                .containsExactlyInAnyOrder("people", "users_name_id");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("# x-trino", "x-trino: {tableName: users}")))
                .hasMessage("Invalid value of tableName in /users: the path is merged into several tables, so set tableName in the paths with path parameters instead: [/users/{id}, /users/{name}/{id}]");
    }

    @Test
    public void getDatadogTablesWithTrimmedPathPrefixes()
    {
        OpenApiConfig config = new OpenApiConfig()
                .setSpecLocation("specs/datadog.yaml")
                .setTrimmedPathPrefixes(List.of("/api/v1", "/api/v2"));
        OpenApiSpec spec = createSpec(config);

        Assertions.assertThat(spec.getTables().keySet())
                .hasSize(DATADOG_SPEC.get().getTables().size())
                .contains("events", "team", "metrics", "query_timeseries")
                .noneMatch(table -> table.startsWith("api_v1_") || table.startsWith("api_v2_"));
        // requests still use the whole path
        Assertions.assertThat(spec.getTableHandle(schemaTableName(SCHEMA_NAME, "query_timeseries")).getInsertPaths())
                .containsExactly(new HttpPath(PathItem.HttpMethod.POST, "/api/v2/query/timeseries"));
    }

    @Test
    public void testSchemaFromTags()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: '1'
                paths:
                  /users:
                    get:
                      tags: [Users]
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /users/{id}:
                    get:
                      tags: [Admin]
                      parameters:
                        - $ref: '#/components/parameters/Id'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /teams:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /teams/{id}:
                    get:
                      tags: [APM Retention Filters]
                      parameters:
                        - $ref: '#/components/parameters/Id'
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /accounts:
                    get:
                      tags: [userAccounts, users]
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                  /status:
                    get:
                      responses:
                        '200':
                          $ref: '#/components/responses/Ok'
                components:
                  parameters:
                    Id:
                      name: id
                      in: path
                      required: true
                      schema:
                        type: string
                  responses:
                    Ok:
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              name:
                                type: string
                """;
        OpenApiSpec spec = parseSpec(specContents, new TableMappingOptions(List.of(), true));

        // tables are named the same way as without schemas, and the first tag of the first path with tags picks the schema
        Assertions.assertThat(spec.getSchemaTableNames()).containsExactlyInAnyOrder(
                schemaTableName("users", "users"),
                schemaTableName("apm_retention_filters", "teams"),
                schemaTableName("user_accounts", "accounts"),
                schemaTableName(SCHEMA_NAME, "status"));
        Assertions.assertThat(spec.getSchemaNames())
                .containsExactlyInAnyOrder(SCHEMA_NAME, "users", "apm_retention_filters", "user_accounts");
        Assertions.assertThat(spec.getTableHandle(schemaTableName("users", "users")).getSelectPaths())
                .containsExactly(new HttpPath(PathItem.HttpMethod.GET, "/users"), new HttpPath(PathItem.HttpMethod.GET, "/users/{id}"));
        Assertions.assertThatThrownBy(() -> spec.getTableHandle(schemaTableName(SCHEMA_NAME, "users")))
                .isInstanceOf(TableNotFoundException.class);
        Assertions.assertThatThrownBy(() -> spec.getTableHandle(schemaTableName("admin", "users")))
                .isInstanceOf(SchemaNotFoundException.class);

        OpenApiSpec specWithoutSchemas = parseSpec(specContents);
        Assertions.assertThat(specWithoutSchemas.getSchemaNames()).containsExactly(SCHEMA_NAME);
        Assertions.assertThat(specWithoutSchemas.getSchemaTableNames()).extracting(SchemaTableName::getTableName)
                .containsExactlyInAnyOrder("users", "teams", "accounts", "status");
    }

    @Test
    public void getGithubTablesWithSchemaFromTags()
    {
        OpenApiConfig config = new OpenApiConfig()
                .setSpecLocation(requireNonNull(getClass().getClassLoader().getResource("github.json")).getFile())
                .setSchemaFromTags(true);
        OpenApiSpec spec = createSpec(config);

        Assertions.assertThat(spec.getSchemaTableNames())
                .hasSize(loadSpec("github.json").getTables().size())
                .contains(
                        schemaTableName("orgs", "orgs"),
                        schemaTableName("actions", "orgs_actions_permissions"),
                        schemaTableName("emojis", "emojis"))
                .noneMatch(table -> table.getSchemaName().equals(SCHEMA_NAME));
    }

    @Test
    public void testParserDropsEmptyGlobalSecurity()
    {
        // OpenApiSpec.parse() restores the empty list, so if this fails after upgrading the parser, that workaround can be removed
        SwaggerParseResult result = new OpenAPIV3Parser().readContents(
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: '1'
                security: []
                paths: {}
                """,
                null,
                new ParseOptions());

        Assertions.assertThat(result.getOpenAPI().getSecurity()).isNull();
    }

    @Test
    public void testResponseOnlyColumnsAreNullableInInsertableTables()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /notes/{note_id}:
                    parameters:
                    - in: path
                      name: note_id
                      required: true
                      schema:
                        type: integer
                    get:
                      responses:
                        "200":
                          description: Note
                          content:
                            application/json:
                              schema:
                                $ref: '#/components/schemas/Note'
                    post:
                      requestBody:
                        content:
                          application/json:
                            schema:
                              type: object
                              required:
                              - text
                              properties:
                                text:
                                  type: string
                      responses:
                        "201":
                          description: Note
                          content:
                            application/json:
                              schema:
                                $ref: '#/components/schemas/Note'
                  /archived_notes/{note_id}:
                    parameters:
                    - in: path
                      name: note_id
                      required: true
                      schema:
                        type: integer
                    get:
                      responses:
                        "200":
                          description: Note
                          content:
                            application/json:
                              schema:
                                $ref: '#/components/schemas/Note'
                components:
                  schemas:
                    Note:
                      type: object
                      required:
                      - id
                      - text
                      properties:
                        id:
                          type: integer
                        text:
                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().get("notes"))
                .filteredOn(column -> !column.getMetadata().isHidden())
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("id", true),
                        Assertions.tuple("text", false),
                        Assertions.tuple("note_id", true));
        Assertions.assertThat(spec.getTables().get("archived_notes"))
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("id", false),
                        Assertions.tuple("text", false),
                        Assertions.tuple("note_id", true));
    }

    @Test
    public void testSqlOperationExtension()
    {
        OpenApiSpec spec = parseSpec(sqlOperationsSpec("select", "[insert, update]", "\"Insert, update\""));

        OpenApiTableHandle search = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "search"));
        Assertions.assertThat(search.getSelectPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.POST, "/search"));
        Assertions.assertThat(search.getInsertPaths()).isEmpty();
        Assertions.assertThat(search.getUpdatePaths()).isEmpty();
        Assertions.assertThat(search.getDeletePaths()).isEmpty();

        // an upsert is used for both INSERT and UPDATE, and the other operations keep their default statements
        OpenApiTableHandle items = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "items"));
        Assertions.assertThat(items.getSelectPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.GET, "/items/{id}"));
        Assertions.assertThat(items.getInsertPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.PUT, "/items/{id}"));
        Assertions.assertThat(items.getUpdatePaths()).containsExactly(new HttpPath(PathItem.HttpMethod.PUT, "/items/{id}"));
        Assertions.assertThat(items.getDeletePaths()).containsExactly(new HttpPath(PathItem.HttpMethod.DELETE, "/items/{id}"));

        OpenApiTableHandle tags = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "tags"));
        Assertions.assertThat(tags.getSelectPaths()).isEmpty();
        Assertions.assertThat(tags.getInsertPaths()).containsExactly(new HttpPath(PathItem.HttpMethod.POST, "/tags"));
        Assertions.assertThat(tags.getUpdatePaths()).containsExactly(new HttpPath(PathItem.HttpMethod.POST, "/tags"));
        Assertions.assertThat(tags.getDeletePaths()).isEmpty();

        // the row ID is needed only by UPDATE and DELETE
        Assertions.assertThat(spec.getTables().get("search")).extracting(OpenApiColumn::getName).doesNotContain(ROW_ID);
        Assertions.assertThat(spec.getTables().get("items")).extracting(OpenApiColumn::getName).startsWith(ROW_ID);
        Assertions.assertThat(spec.getTables().get("tags")).extracting(OpenApiColumn::getName).startsWith(ROW_ID);
    }

    @Test
    public void testInvalidSqlOperationExtension()
    {
        Assertions.assertThatThrownBy(() -> parseSpec(sqlOperationsSpec("upsert", "update", "insert")))
                .hasMessage("Invalid value of sqlOperation in POST /search: 'upsert', must be one of: select, insert, update, delete");
        Assertions.assertThatThrownBy(() -> parseSpec(sqlOperationsSpec("select", "[insert, merge]", "insert")))
                .hasMessage("Invalid value of sqlOperation in PUT /items/{id}: 'merge', must be one of: select, insert, update, delete");
        Assertions.assertThatThrownBy(() -> parseSpec(sqlOperationsSpec("select", "[]", "insert")))
                .hasMessage("Invalid value of sqlOperation in PUT /items/{id}: it must not be empty");
        Assertions.assertThatThrownBy(() -> parseSpec(sqlOperationsSpec("select", "update", "\"insert,\"")))
                .hasMessage("Invalid value of sqlOperation in POST /tags: '', must be one of: select, insert, update, delete");
    }

    private static String sqlOperationsSpec(String searchOperation, String itemsOperation, String tagsOperation)
    {
        return """
               openapi: 3.0.0
               info:
                 title: test
                 version: 1.0
               paths:
                 /search:
                   post:
                     x-trino:
                       sqlOperation: %s
                     requestBody:
                       content:
                         application/json:
                           schema:
                             type: object
                             properties:
                               query:
                                 type: string
                     responses:
                       "200":
                         $ref: '#/components/responses/Items'
                 /items/{id}:
                   parameters:
                   - in: path
                     name: id
                     required: true
                     schema:
                       type: integer
                   get:
                     responses:
                       "200":
                         $ref: '#/components/responses/Items'
                   put:
                     x-trino:
                       sqlOperation: %s
                     requestBody:
                       $ref: '#/components/requestBodies/Item'
                     responses:
                       "200":
                         $ref: '#/components/responses/Items'
                   delete:
                     responses:
                       "200":
                         $ref: '#/components/responses/Items'
                 /tags:
                   post:
                     x-trino:
                       sqlOperation: %s
                     requestBody:
                       $ref: '#/components/requestBodies/Item'
                     responses:
                       "200":
                         $ref: '#/components/responses/Items'
               components:
                 requestBodies:
                   Item:
                     content:
                       application/json:
                         schema:
                           $ref: '#/components/schemas/Item'
                 responses:
                   Items:
                     description: Items
                     content:
                       application/json:
                         schema:
                           type: array
                           items:
                             $ref: '#/components/schemas/Item'
                 schemas:
                   Item:
                     type: object
                     properties:
                       id:
                         type: integer
                       name:
                         type: string
               """.formatted(searchOperation, itemsOperation, tagsOperation);
    }

    @Test
    public void testPatchIsPreferredForUpdate()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    put:
                      requestBody:
                        $ref: '#/components/requestBodies/Item'
                      responses:
                        "200":
                          $ref: '#/components/responses/Item'
                  /items/{id}:
                    parameters:
                    - in: path
                      name: id
                      required: true
                      schema:
                        type: integer
                    get:
                      responses:
                        "200":
                          $ref: '#/components/responses/Item'
                    put:
                      requestBody:
                        $ref: '#/components/requestBodies/Item'
                      responses:
                        "200":
                          $ref: '#/components/responses/Item'
                    patch:
                      requestBody:
                        $ref: '#/components/requestBodies/Item'
                      responses:
                        "200":
                          $ref: '#/components/responses/Item'
                  /tags/{id}:
                    parameters:
                    - in: path
                      name: id
                      required: true
                      schema:
                        type: integer
                    get:
                      responses:
                        "200":
                          $ref: '#/components/responses/Item'
                    put:
                      x-trino:
                        sqlOperation: update
                      requestBody:
                        $ref: '#/components/requestBodies/Item'
                      responses:
                        "200":
                          $ref: '#/components/responses/Item'
                    patch:
                      requestBody:
                        $ref: '#/components/requestBodies/Item'
                      responses:
                        "200":
                          $ref: '#/components/responses/Item'
                components:
                  requestBodies:
                    Item:
                      content:
                        application/json:
                          schema:
                            $ref: '#/components/schemas/Item'
                  responses:
                    Item:
                      description: Item
                      content:
                        application/json:
                          schema:
                            $ref: '#/components/schemas/Item'
                  schemas:
                    Item:
                      type: object
                      properties:
                        id:
                          type: integer
                        name:
                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        // only the path with both methods prefers PATCH, and the PUT without path parameters identifies items by the ID in the request body
        Assertions.assertThat(spec.getTableHandle(schemaTableName(SCHEMA_NAME, "items")).getUpdatePaths()).containsExactly(
                new HttpPath(PathItem.HttpMethod.PUT, "/items"),
                new HttpPath(PathItem.HttpMethod.PATCH, "/items/{id}"));
        // PUT is used when it's the only one marked for UPDATE
        Assertions.assertThat(spec.getTableHandle(schemaTableName(SCHEMA_NAME, "tags")).getUpdatePaths()).containsExactly(
                new HttpPath(PathItem.HttpMethod.PUT, "/tags/{id}"));
    }

    @Test
    public void testPaginatedResultsNullability()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /runs:
                    get:
                      parameters:
                      - in: query
                        name: page
                        schema:
                          type: integer
                      x-trino:
                        pageParam: page
                        resultsPath: $response.body#/results
                      responses:
                        "200":
                          description: Runs
                          content:
                            application/json:
                              schema:
                                $ref: '#/components/schemas/RunPage'
                  /nested_runs:
                    get:
                      x-trino:
                        resultsPath: $response.body#/data/results
                      responses:
                        "200":
                          description: Runs
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  data:
                                    $ref: '#/components/schemas/RunPage'
                  /all_runs:
                    get:
                      responses:
                        "200":
                          description: Runs
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  $ref: '#/components/schemas/Run'
                components:
                  schemas:
                    RunPage:
                      type: object
                      required:
                      - results
                      - total
                      properties:
                        results:
                          type: array
                          items:
                            $ref: '#/components/schemas/Run'
                        total:
                          type: integer
                        next:
                          type: string
                    Run:
                      type: object
                      required:
                      - runId
                      - name
                      - note
                      properties:
                        runId:
                          type: integer
                        name:
                          type: string
                        note:
                          type: string
                          nullable: true
                        comment:
                          type: string
                        label:
                          type: string
                          nullable: false
                """;
        OpenApiSpec spec = parseSpec(specContents);

        // fields next to the results are hidden
        Assertions.assertThat(spec.getTables().get("runs"))
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable(), column -> column.getMetadata().isHidden())
                .containsExactly(
                        Assertions.tuple("total", false, true),
                        Assertions.tuple("next", true, true),
                        Assertions.tuple("run_id", false, false),
                        Assertions.tuple("name", false, false),
                        Assertions.tuple("note", true, false),
                        Assertions.tuple("comment", true, false),
                        Assertions.tuple("label", true, false),
                        Assertions.tuple("page", true, true));
        Assertions.assertThat(spec.getTables().get("nested_runs"))
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("run_id", false),
                        Assertions.tuple("name", false),
                        Assertions.tuple("note", true),
                        Assertions.tuple("comment", true),
                        Assertions.tuple("label", true));
        Assertions.assertThat(spec.getTables().get("all_runs"))
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("run_id", false),
                        Assertions.tuple("name", false),
                        Assertions.tuple("note", true),
                        Assertions.tuple("comment", true),
                        Assertions.tuple("label", true));
    }

    @Test
    public void testColumnsMissingFromSomeSelectPathsAreNullable()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /orgs:
                    get:
                      responses:
                        "200":
                          description: Orgs
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  required:
                                  - id
                                  properties:
                                    id:
                                      type: integer
                  /orgs/{org}:
                    get:
                      parameters:
                      - in: path
                        name: org
                        required: true
                        schema:
                          type: string
                      responses:
                        "200":
                          description: Org
                          content:
                            application/json:
                              schema:
                                type: object
                                required:
                                - id
                                - name
                                properties:
                                  id:
                                    type: integer
                                  name:
                                    type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        // selecting all orgs uses /orgs, which doesn't return the name
        Assertions.assertThat(spec.getTables().get("orgs"))
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("id", false),
                        Assertions.tuple("name", true),
                        Assertions.tuple("org", true));
    }

    @Test
    public void testFieldsNextToResultsAreHidden()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /runs:
                    get:
                      x-trino:
                        resultsPath: $response.body#/results
                      responses:
                        "200":
                          description: Runs
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  id:
                                    type: integer
                                  attempts:
                                    type: integer
                                  has_more:
                                    type: boolean
                                  results:
                                    type: array
                                    items:
                                      $ref: '#/components/schemas/Run'
                  /runs/{run_id}:
                    get:
                      parameters:
                      - in: path
                        name: run_id
                        required: true
                        schema:
                          type: integer
                      responses:
                        "200":
                          description: Run
                          content:
                            application/json:
                              schema:
                                allOf:
                                - $ref: '#/components/schemas/Run'
                                - type: object
                                  properties:
                                    attempts:
                                      type: integer
                components:
                  schemas:
                    Run:
                      type: object
                      properties:
                        id:
                          type: integer
                        name:
                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        // the id is read from the results, and the number of attempts is also returned for a single run
        Assertions.assertThat(spec.getTables().get("runs"))
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isHidden())
                .containsExactly(
                        Assertions.tuple("attempts", false),
                        Assertions.tuple("has_more", true),
                        Assertions.tuple("id", false),
                        Assertions.tuple("name", false),
                        Assertions.tuple("run_id", false));
    }

    @Test
    public void testOpenApi31NullableResults()
    {
        String specContents =
                """
                openapi: 3.1.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /runs:
                    get:
                      x-trino:
                        resultsPath: $response.body#/results
                      responses:
                        "200":
                          description: Runs
                          content:
                            application/json:
                              schema:
                                type: object
                                required:
                                - results
                                properties:
                                  results:
                                    type: array
                                    items:
                                      type: object
                                      required:
                                      - name
                                      - note
                                      properties:
                                        name:
                                          type: string
                                        note:
                                          type:
                                          - string
                                          - "null"
                                        comment:
                                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().get("runs"))
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("name", false),
                        Assertions.tuple("note", true),
                        Assertions.tuple("comment", true));
    }

    @Test
    public void testArrayRequestBodyRequiredProperties()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /bulk_items:
                    post:
                      requestBody:
                        content:
                          application/json:
                            schema:
                              type: array
                              items:
                                type: object
                                required:
                                - name
                                properties:
                                  name:
                                    type: string
                                  note:
                                    type: string
                      responses:
                        "200":
                          description: OK
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  count:
                                    type: integer
                  /bulk_values:
                    post:
                      requestBody:
                        content:
                          application/json:
                            schema:
                              type: array
                              # some specs list required item properties in the array schema
                              required:
                              - key
                              items:
                                type: object
                                properties:
                                  key:
                                    type: string
                                  value:
                                    type: string
                      responses:
                        "200":
                          description: OK
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  count:
                                    type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Map<HttpPath, ParameterLocation> bulkItemsBody = Map.of(new HttpPath(PathItem.HttpMethod.POST, "/bulk_items"), ParameterLocation.BODY);
        Assertions.assertThat(spec.getTables().get("bulk_items"))
                .filteredOn(column -> !column.getMetadata().isHidden())
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable(), OpenApiColumn::getRequiresPredicate, OpenApiColumn::getOptionalPredicate)
                .containsExactly(
                        Assertions.tuple("count", true, Map.of(), Map.of()),
                        Assertions.tuple("name", false, bulkItemsBody, Map.of()),
                        Assertions.tuple("note", true, Map.of(), bulkItemsBody));
        Map<HttpPath, ParameterLocation> bulkValuesBody = Map.of(new HttpPath(PathItem.HttpMethod.POST, "/bulk_values"), ParameterLocation.BODY);
        Assertions.assertThat(spec.getTables().get("bulk_values"))
                .filteredOn(column -> !column.getMetadata().isHidden())
                .extracting(OpenApiColumn::getName, column -> column.getMetadata().isNullable(), OpenApiColumn::getRequiresPredicate, OpenApiColumn::getOptionalPredicate)
                .containsExactly(
                        Assertions.tuple("count", true, Map.of(), Map.of()),
                        Assertions.tuple("key", false, bulkValuesBody, Map.of()),
                        Assertions.tuple("value", true, Map.of(), bulkValuesBody));
    }

    @Test
    public void testFormRequestBodyFields()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /tokens:
                    post:
                      requestBody:
                        content:
                          application/x-www-form-urlencoded:
                            schema:
                              type: object
                              required:
                              - grant_type
                              properties:
                                grant_type:
                                  type: string
                                scope:
                                  type: array
                                  items:
                                    type: string
                      responses:
                        "200":
                          description: OK
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  access_token:
                                    type: string
                  /pets:
                    post:
                      requestBody:
                        content:
                          application/x-www-form-urlencoded:
                            schema:
                              type: object
                              properties:
                                form_name:
                                  type: string
                          application/json:
                            schema:
                              type: object
                              properties:
                                name:
                                  type: string
                      responses:
                        "200":
                          description: OK
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  id:
                                    type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Map<HttpPath, ParameterLocation> tokensBody = Map.of(new HttpPath(PathItem.HttpMethod.POST, "/tokens"), ParameterLocation.BODY);
        Assertions.assertThat(spec.getTables().get("tokens"))
                .filteredOn(column -> !column.getMetadata().isHidden())
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, OpenApiColumn::getRequiresPredicate, OpenApiColumn::getOptionalPredicate)
                .containsExactly(
                        Assertions.tuple("access_token", VARCHAR, Map.of(), Map.of()),
                        Assertions.tuple("grant_type", VARCHAR, tokensBody, Map.of()),
                        Assertions.tuple("scope", new ArrayType(VARCHAR), Map.of(), tokensBody));
        // fields of the form body are ignored when the operation also accepts JSON
        Assertions.assertThat(spec.getTables().get("pets"))
                .filteredOn(column -> !column.getMetadata().isHidden())
                .extracting(OpenApiColumn::getName)
                .containsExactly("id", "name");
    }

    @Test
    public void testUnsupportedFormRequestBodies()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /tokens:
                    post:
                      requestBody:
                        content:
                          application/x-www-form-urlencoded:
                            schema:
                              type: object
                              properties:
                                scope:
                                  type: array
                                  items:
                                    type: string
                            encoding:
                              scope:
                                style: form
                                contentType: text/plain
                      responses:
                        "200":
                          description: OK
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  access_token:
                                    type: string
                """;
        Assertions.assertThat(parseSpec(specContents).getTables().get("tokens"))
                .extracting(OpenApiColumn::getName)
                .contains("scope");

        String nestedObject =
                """
                                scope:
                                  type: object
                                  properties:
                                    name:
                                      type: string
                """;
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace(
                        """
                                        scope:
                                          type: array
                                          items:
                                            type: string
                        """,
                        nestedObject)))
                .hasMessage("Field scope of the form request body of POST /tokens is an object or an array of objects or arrays, which can't be sent as a form field");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("    type: string\n            encoding:", "    type: object\n            encoding:")))
                .hasMessage("Field scope of the form request body of POST /tokens is an object or an array of objects or arrays, which can't be sent as a form field");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace(
                        """
                                    schema:
                                      type: object
                        """,
                        """
                                    schema:
                                      type: array
                                      items:
                                        type: string
                        """)))
                .hasMessage("Request body of POST /tokens is a form, but its schema is an array, and a form can only send the properties of an object");
        for (String encoding : List.of("style: spaceDelimited", "explode: false", "allowReserved: true", "contentType: application/json")) {
            Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("style: form\n                contentType: text/plain", encoding)))
                    .hasMessage("Field scope of the form request body of POST /tokens has a custom encoding, but only the form style with explode is supported, " +
                            "without allowReserved, and with the text/plain content type");
        }

        // multipart bodies fail only when they're sent, so other operations of the spec can still be used
        OpenApiSpec multipartSpec = parseSpec(specContents.replace("application/x-www-form-urlencoded:", "multipart/form-data:"));
        Assertions.assertThat(multipartSpec.getTables().get("tokens"))
                .extracting(OpenApiColumn::getName)
                .containsExactly("access_token");
        Assertions.assertThat(multipartSpec.getMultipartRequestMediaType(new HttpPath(PathItem.HttpMethod.POST, "/tokens"))).contains("multipart/form-data");
        Assertions.assertThat(parseSpec(specContents).getMultipartRequestMediaType(new HttpPath(PathItem.HttpMethod.POST, "/tokens"))).isEmpty();
    }

    @Test
    public void testUnionResponses()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /one_of:
                    get:
                      responses:
                        "200":
                          description: Views or an error
                          content:
                            application/json:
                              schema:
                                oneOf:
                                - $ref: "#/components/schemas/Views"
                                - $ref: "#/components/schemas/Error"
                  /one_of_list:
                    get:
                      responses:
                        "200":
                          description: Views or errors
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  oneOf:
                                  - $ref: "#/components/schemas/Views"
                                  - $ref: "#/components/schemas/Error"
                  /any_of:
                    get:
                      responses:
                        "200":
                          description: Views or an error
                          content:
                            application/json:
                              schema:
                                anyOf:
                                - $ref: "#/components/schemas/Views"
                                - $ref: "#/components/schemas/Error"
                  /any_of_list:
                    get:
                      responses:
                        "200":
                          description: Views or errors
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  anyOf:
                                  - $ref: "#/components/schemas/Views"
                                  - $ref: "#/components/schemas/Error"
                  /all_of:
                    get:
                      responses:
                        "200":
                          description: Views with an error
                          content:
                            application/json:
                              schema:
                                allOf:
                                - $ref: "#/components/schemas/Views"
                                - $ref: "#/components/schemas/Error"
                  /all_of_list:
                    get:
                      responses:
                        "200":
                          description: Views with errors
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  allOf:
                                  - $ref: "#/components/schemas/Views"
                                  - $ref: "#/components/schemas/Error"
                components:
                  schemas:
                    Views:
                      type: object
                      required:
                      - views
                      properties:
                        views:
                          type: array
                          items:
                            type: string
                        total:
                          type: integer
                          description: Number of views
                    Error:
                      type: object
                      required:
                      - code
                      properties:
                        code:
                          type: integer
                        message:
                          type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        for (String table : List.of("one_of", "one_of_list", "any_of", "any_of_list")) {
            Assertions.assertThat(spec.getTables().get(table))
                    .as(table)
                    .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable(), column -> column.getMetadata().getComment())
                    .containsExactly(
                            Assertions.tuple("views", new ArrayType(VARCHAR), true, Optional.empty()),
                            Assertions.tuple("total", BIGINT, true, Optional.of("Number of views")),
                            Assertions.tuple("code", BIGINT, true, Optional.empty()),
                            Assertions.tuple("message", VARCHAR, true, Optional.empty()));
        }
        // properties of all allOf parts are always present, so they keep being required
        for (String table : List.of("all_of", "all_of_list")) {
            Assertions.assertThat(spec.getTables().get(table))
                    .as(table)
                    .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                    .containsExactly(
                            Assertions.tuple("views", new ArrayType(VARCHAR), false),
                            Assertions.tuple("total", BIGINT, true),
                            Assertions.tuple("code", BIGINT, false),
                            Assertions.tuple("message", VARCHAR, true));
        }
    }

    @Test
    public void testUnionResponseWithResultsPath()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      x-trino:
                        resultsPath: $response.body#/results
                        errorPath: $response.body#/message
                      responses:
                        "200":
                          description: Items or an error
                          content:
                            application/json:
                              schema:
                                oneOf:
                                - type: object
                                  properties:
                                    results:
                                      type: array
                                      items:
                                        oneOf:
                                        - type: object
                                          properties:
                                            name:
                                              type: string
                                        - type: object
                                          properties:
                                            id:
                                              type: integer
                                - type: object
                                  properties:
                                    message:
                                      type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().get("items"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("message", VARCHAR),
                        Assertions.tuple("name", VARCHAR),
                        Assertions.tuple("id", BIGINT));
    }

    @Test
    public void testUnionResponseWithConflictingPropertyTypes()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /status:
                    get:
                      responses:
                        "200":
                          description: Status or an error
                          content:
                            application/json:
                              schema:
                                oneOf:
                                - type: object
                                  properties:
                                    code:
                                      type: string
                                      description: Status code
                                    state:
                                      type: string
                                - type: object
                                  properties:
                                    code:
                                      type: integer
                                      description: Error code
                                    state:
                                      type: string
                                      description: Error state
                """;
        OpenApiSpec spec = parseSpec(specContents);

        List<OpenApiColumn> columns = spec.getTables().get("status");
        Assertions.assertThat(columns)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().getComment())
                .containsExactly(
                        Assertions.tuple("code", VARCHAR, Optional.of("Status code")),
                        Assertions.tuple("state", VARCHAR, Optional.empty()));
        Assertions.assertThat(columns.getFirst().getSourceType())
                .matches(JsonTrinoConverter::isUnion);
        Assertions.assertThat(columns.getLast().getSourceType())
                .matches(schema -> !JsonTrinoConverter.isUnion(schema));
    }

    @Test
    public void testUnionOfObjectAndArrayResponses()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /contents:
                    get:
                      responses:
                        "200":
                          description: A file or a directory listing
                          content:
                            application/json:
                              schema:
                                $ref: "#/components/schemas/Contents"
                  /contents_results:
                    get:
                      x-trino:
                        resultsPath: $response.body#/results
                      responses:
                        "200":
                          description: A file or a directory listing
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  results:
                                    $ref: "#/components/schemas/Contents"
                components:
                  schemas:
                    Contents:
                      oneOf:
                      - $ref: "#/components/schemas/File"
                      - type: array
                        items:
                          $ref: "#/components/schemas/Entry"
                      - type: array
                        items:
                          type: array
                          items:
                            $ref: "#/components/schemas/Entry"
                    File:
                      type: object
                      properties:
                        name:
                          type: string
                        content:
                          type: string
                    Entry:
                      type: object
                      properties:
                        name:
                          type: string
                        size:
                          type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        for (String table : List.of("contents", "contents_results")) {
            Assertions.assertThat(spec.getTables().get(table))
                    .as(table)
                    .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                    .containsExactly(
                            Assertions.tuple("name", VARCHAR, true),
                            Assertions.tuple("content", VARCHAR, true),
                            Assertions.tuple("size", BIGINT, true));
        }
    }

    @Test
    public void testResultsPathToMissingField()
    {
        String specContents = resultsPathSpec(
                """
                type: object
                properties:
                  name:
                    type: string
                """);

        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace("$response.body#/data/results", "$response.body#/data/items")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of resultsPath of GET /items: $response.body#/data/items, the response has no field items");
    }

    @Test
    public void testComplexJsonPointersAreRejected()
    {
        String specContents = resultsPathSpec(
                """
                type: array
                items:
                  type: object
                  properties:
                    name:
                      type: string
                """);
        String resultsPath = "resultsPath: $response.body#/data/results\n";

        // without the # separator, the expression is not a JSON pointer, so it can't be read as one
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace(resultsPath, "resultsPath: $response.body/data/results\n")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of resultsPath: $response.body/data/results. Complex JSON pointer or JSON path expressions are not supported");
        Assertions.assertThatThrownBy(() -> parseSpec(specContents.replace(resultsPath, resultsPath + "        totalResultsPath: $response.body/total\n")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of totalResultsPath: $response.body/total. Complex JSON pointer or JSON path expressions are not supported");
    }

    @Test
    public void testResultsPathToScalar()
    {
        Assertions.assertThatThrownBy(() -> parseSpec(resultsPathSpec("type: string")))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of resultsPath of GET /items: $response.body#/data/results, it must point to an array, an object, or a union of them");
        Assertions.assertThatThrownBy(() -> parseSpec(resultsPathSpec(
                        """
                        type: integer
                        nullable: true
                        """)))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of resultsPath of GET /items: $response.body#/data/results, it must point to an array, an object, or a union of them");
    }

    @Test
    public void testResultsPathToArrayOrObject()
    {
        Assertions.assertThat(parseSpec(resultsPathSpec(
                        """
                        type: array
                        items:
                          type: object
                          properties:
                            name:
                              type: string
                        """)).getTables().get("items"))
                .extracting(OpenApiColumn::getName)
                .contains("name");
        Assertions.assertThat(parseSpec(resultsPathSpec(
                        """
                        type: object
                        properties:
                          name:
                            type: string
                        """)).getTables().get("items"))
                .extracting(OpenApiColumn::getName)
                .contains("name");
    }

    @Test
    public void testResultsPathToUnion()
    {
        Assertions.assertThat(parseSpec(resultsPathSpec(
                        """
                        oneOf:
                        - type: object
                          properties:
                            name:
                              type: string
                        - type: array
                          items:
                            type: object
                            properties:
                              id:
                                type: integer
                        """)).getTables().get("items"))
                .extracting(OpenApiColumn::getName)
                .contains("name", "id");
        Assertions.assertThatThrownBy(() -> parseSpec(resultsPathSpec(
                        """
                        oneOf:
                        - type: object
                          properties:
                            name:
                              type: string
                        - type: string
                        """)))
                .isInstanceOfSatisfying(TrinoException.class, e -> Assertions.assertThat(e.getErrorCode()).isEqualTo(OPENAPI_INVALID_SPEC.toErrorCode()))
                .hasMessage("Invalid value of resultsPath of GET /items: $response.body#/data/results, it must point to an array, an object, or a union of them");
    }

    @Test
    public void testPlainValueResponses()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /names:
                    get:
                      responses:
                        "200":
                          description: Names
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: string
                                  description: A name
                  /scores:
                    get:
                      responses:
                        "200":
                          description: Scores, some of them missing
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: number
                                  format: double
                                  nullable: true
                  /tags:
                    get:
                      responses:
                        "200":
                          description: Tags, which can be names or numbers
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  oneOf:
                                  - type: string
                                  - type: integer
                """;
        Map<String, List<OpenApiColumn>> tables = parseSpec(specContents).getTables();

        Assertions.assertThat(tables.get("names"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable(), column -> column.getMetadata().getComment(), OpenApiColumn::getPlainValuePaths)
                .containsExactly(Assertions.tuple("value", VARCHAR, false, Optional.of("A name"), Set.of(new HttpPath(PathItem.HttpMethod.GET, "/names"))));
        Assertions.assertThat(tables.get("scores"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                .containsExactly(Assertions.tuple("value", DOUBLE, true));
        Assertions.assertThat(tables.get("tags"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(Assertions.tuple("value", VARCHAR));
    }

    @Test
    public void testDynamicKeyResponses()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /inventory:
                    get:
                      responses:
                        "200":
                          description: Quantities by status
                          content:
                            application/json:
                              schema:
                                type: object
                                additionalProperties:
                                  type: integer
                                  format: int32
                  /snippets:
                    get:
                      x-trino:
                        resultsPath: $response.body#/files
                      responses:
                        "200":
                          description: Snippets by file path
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  total:
                                    type: integer
                                  files:
                                    type: object
                                    additionalProperties:
                                      type: object
                                      required:
                                      - path
                                      properties:
                                        path:
                                          type: string
                                        lines:
                                          type: array
                                          items:
                                            type: integer
                  /settings:
                    get:
                      responses:
                        "200":
                          description: Settings of any type
                          content:
                            application/json:
                              schema:
                                type: object
                                additionalProperties: true
                  /labels:
                    get:
                      responses:
                        "200":
                          description: Labels by name
                          content:
                            application/json:
                              schema:
                                type: object
                                additionalProperties:
                                  type: object
                                  properties:
                                    key:
                                      type: string
                  /flags:
                    get:
                      parameters:
                      - name: key
                        in: query
                        schema:
                          type: string
                      responses:
                        "200":
                          description: Flags with names starting with the key
                          content:
                            application/json:
                              schema:
                                type: object
                                additionalProperties:
                                  type: boolean
                """;
        Map<String, List<OpenApiColumn>> tables = parseSpec(specContents).getTables();

        Assertions.assertThat(tables.get("inventory"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable(), OpenApiColumn::getEntryKeyPaths, OpenApiColumn::getPlainValuePaths)
                .containsExactly(
                        Assertions.tuple("key", VARCHAR, false, Set.of(new HttpPath(PathItem.HttpMethod.GET, "/inventory")), Set.of()),
                        Assertions.tuple("value", INTEGER, false, Set.of(), Set.of(new HttpPath(PathItem.HttpMethod.GET, "/inventory"))));
        Assertions.assertThat(tables.get("snippets"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable(), column -> column.getMetadata().isHidden())
                .containsExactly(
                        Assertions.tuple("total", BIGINT, true, true),
                        Assertions.tuple("key", VARCHAR, false, false),
                        Assertions.tuple("path", VARCHAR, false, false),
                        Assertions.tuple("lines", new ArrayType(BIGINT), true, false));
        Assertions.assertThat(tables.get("settings"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("key", VARCHAR, false),
                        Assertions.tuple("value", VARCHAR, true));
        // the field of the entries keeps its name, because it comes from the API
        Assertions.assertThat(tables.get("labels"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getSourceName, OpenApiColumn::getEntryKeyPaths)
                .containsExactly(
                        Assertions.tuple("key_2", "key_2", Set.of(new HttpPath(PathItem.HttpMethod.GET, "/labels"))),
                        Assertions.tuple("key", "key", Set.of()));
        Assertions.assertThat(tables.get("flags"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::isRequestOnly, OpenApiColumn::getEntryKeyPaths)
                .containsExactly(
                        Assertions.tuple("key_2", false, Set.of(new HttpPath(PathItem.HttpMethod.GET, "/flags"))),
                        Assertions.tuple("value", false, Set.of()),
                        Assertions.tuple("key", true, Set.of()));
    }

    @Test
    public void testObjectsWithPropertiesAndDynamicKeys()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /instances:
                    get:
                      responses:
                        "200":
                          description: An instance, which can have other properties
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  id:
                                    type: string
                                additionalProperties: {}
                """;

        Assertions.assertThat(parseSpec(specContents).getTables().get("instances"))
                .extracting(OpenApiColumn::getName)
                .containsExactly("id");
    }

    @Test
    public void testTablesWithoutColumns()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /count:
                    get:
                      responses:
                        "200":
                          description: The number of items
                          content:
                            application/json:
                              schema:
                                type: integer
                  /names:
                    get:
                      responses:
                        "200":
                          description: Names
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables()).containsOnlyKeys("names");
        Assertions.assertThatThrownBy(() -> spec.getTableHandle(schemaTableName(SCHEMA_NAME, "count")))
                .isInstanceOf(TableNotFoundException.class);
    }

    @Test
    public void testPlainValueResultsNextToValueField()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      x-trino:
                        resultsPath: $response.body#/results
                      responses:
                        "200":
                          description: Item IDs and their total value
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  value:
                                    type: string
                                  results:
                                    type: array
                                    items:
                                      type: integer
                  /names:
                    get:
                      parameters:
                      - name: value
                        in: query
                        schema:
                          type: string
                      responses:
                        "200":
                          description: Names matching the value
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: string
                """;
        Map<String, List<OpenApiColumn>> tables = parseSpec(specContents).getTables();

        Assertions.assertThat(tables.get("items"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isHidden(), OpenApiColumn::getPlainValuePaths)
                .containsExactly(
                        Assertions.tuple("value", VARCHAR, true, Set.of()),
                        Assertions.tuple("value_2", BIGINT, false, Set.of(new HttpPath(PathItem.HttpMethod.GET, "/items"))));
        // otherwise, the parameter would be merged with the column, and rows would have the filter instead of the element
        Assertions.assertThat(tables.get("names"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::isRequestOnly, OpenApiColumn::getPlainValuePaths)
                .containsExactly(
                        Assertions.tuple("value_2", false, Set.of(new HttpPath(PathItem.HttpMethod.GET, "/names"))),
                        Assertions.tuple("value", true, Set.of()));
    }

    @Test
    public void testNestedObjectUnions()
            throws JsonProcessingException
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /events:
                    get:
                      responses:
                        "200":
                          description: Events
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    actor:
                                      oneOf:
                                      - $ref: "#/components/schemas/Bot"
                                      - $ref: "#/components/schemas/Person"
                                    value:
                                      oneOf:
                                      - type: string
                                      - type: object
                                        properties:
                                          name:
                                            type: string
                components:
                  schemas:
                    Bot:
                      type: object
                      properties:
                        id:
                          type: string
                        bot_name:
                          type: string
                        meta:
                          type: object
                          properties:
                            a:
                              type: string
                    Person:
                      type: object
                      properties:
                        id:
                          type: integer
                        email:
                          type: string
                        meta:
                          type: object
                          properties:
                            b:
                              type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        List<OpenApiColumn> columns = spec.getTables().get("events");
        RowType actorType = RowType.from(List.of(
                RowType.field("id", VARCHAR),
                RowType.field("bot_name", VARCHAR),
                RowType.field("meta", RowType.from(List.of(
                        RowType.field("a", VARCHAR),
                        RowType.field("b", BIGINT)))),
                RowType.field("email", VARCHAR)));
        Assertions.assertThat(columns)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("actor", actorType),
                        Assertions.tuple("value", VARCHAR));

        // fields missing from the value are NULL, and they're not sent back, so the value still matches one alternative
        OpenApiColumn actor = columns.getFirst();
        ObjectMapper objectMapper = new ObjectMapper();
        SqlRow row = (SqlRow) JsonTrinoConverter.convert(objectMapper.readTree("{\"id\": 7, \"email\": \"a@b.c\", \"meta\": {\"b\": 1}}"), actor.getType(), actor.getSourceType());
        Assertions.assertThat(row.getRawFieldBlock(1).isNull(row.getRawIndex())).isTrue();
        JsonNode node = JsonTrinoConverter.convertRow(row, actorType, actor.getSourceType(), objectMapper);
        Assertions.assertThat(objectMapper.writeValueAsString(node)).isEqualTo("{\"id\":7,\"meta\":{\"b\":1},\"email\":\"a@b.c\"}");
    }

    @Test
    public void testNestedUnionOfObjectArrays()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /rules:
                    get:
                      responses:
                        "200":
                          description: Rules
                          content:
                            application/json:
                              schema:
                                type: object
                                properties:
                                  queries:
                                    oneOf:
                                    - type: array
                                      items:
                                        type: object
                                        properties:
                                          name:
                                            type: string
                                    - type: array
                                      items:
                                        type: object
                                        properties:
                                          id:
                                            type: integer
                                  values:
                                    oneOf:
                                    - type: array
                                      items:
                                        type: string
                                    - type: array
                                      items:
                                        type: object
                                        properties:
                                          id:
                                            type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().get("rules"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("queries", new ArrayType(RowType.from(List.of(
                                RowType.field("name", VARCHAR),
                                RowType.field("id", BIGINT))))),
                        Assertions.tuple("values", VARCHAR));
    }

    @Test
    public void testUnionsWithNullAlternative()
    {
        String specContents =
                """
                openapi: 3.1.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /events:
                    get:
                      responses:
                        "200":
                          description: Events
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    count:
                                      anyOf:
                                      - type: integer
                                      - type: "null"
                                    created_at:
                                      oneOf:
                                      - type: string
                                        format: date-time
                                      - type: "null"
                                    tags:
                                      anyOf:
                                      - type: array
                                        items:
                                          type: string
                                      - type: "null"
                                    owner:
                                      anyOf:
                                      - type: object
                                        properties:
                                          login:
                                            type: string
                                      - type: "null"
                                    labels:
                                      anyOf:
                                      - type: object
                                        additionalProperties:
                                          type: integer
                                      - type: "null"
                                    ratio:
                                      type: object
                                      properties:
                                        value:
                                          anyOf:
                                          - type: number
                                            format: double
                                          - type: "null"
                                    value:
                                      anyOf:
                                      - type: integer
                                      - type: string
                                      - type: "null"
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().get("events"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("count", BIGINT, true),
                        Assertions.tuple("created_at", TIMESTAMP_MILLIS, true),
                        Assertions.tuple("tags", new ArrayType(VARCHAR), true),
                        Assertions.tuple("owner", RowType.from(List.of(RowType.field("login", VARCHAR))), true),
                        Assertions.tuple("labels", new MapType(VARCHAR, BIGINT, new TypeOperators()), true),
                        Assertions.tuple("ratio", RowType.from(List.of(RowType.field("value", DOUBLE))), true),
                        // a union of more than one type holds the raw JSON value
                        Assertions.tuple("value", VARCHAR, true));
        // values are decoded and serialized using the schema of the alternative that isn't null
        Assertions.assertThat(spec.getTables().get("events"))
                .filteredOn(column -> !column.getName().equals("value"))
                .allSatisfy(column -> Assertions.assertThat(JsonTrinoConverter.isUnion(column.getSourceType())).isFalse());
    }

    @Test
    public void testRequiredUnionsWithNullAlternativeAreNullable()
    {
        String specContents =
                """
                openapi: 3.1.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /events:
                    get:
                      responses:
                        "200":
                          description: Events
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  required:
                                  - id
                                  - count
                                  - created_at
                                  - tags
                                  properties:
                                    id:
                                      type: integer
                                    count:
                                      anyOf:
                                      - type: integer
                                      - type: "null"
                                    created_at:
                                      oneOf:
                                      - type: string
                                        format: date-time
                                      - type: "null"
                                    tags:
                                      anyOf:
                                      - type: array
                                        items:
                                          type: string
                                      - type: "null"
                                    note:
                                      anyOf:
                                      - type: string
                                      - type: "null"
                """;
        OpenApiSpec spec = parseSpec(specContents);
        OpenApiTableHandle table = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "events"));

        // required properties can still be null, so TopN pushdown can't assume they have no NULL values
        Assertions.assertThat(spec.getTables().get("events"))
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable(), column -> column.isResponseRequired(table.getSelectPaths()))
                .containsExactly(
                        Assertions.tuple("id", BIGINT, false, true),
                        Assertions.tuple("count", BIGINT, true, false),
                        Assertions.tuple("created_at", TIMESTAMP_MILLIS, true, false),
                        Assertions.tuple("tags", new ArrayType(VARCHAR), true, false),
                        Assertions.tuple("note", VARCHAR, true, false));
    }

    @Test
    public void testTuples()
            throws JsonProcessingException
    {
        String specContents =
                """
                openapi: 3.1.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /shapes:
                    get:
                      responses:
                        "200":
                          description: Shapes
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    closed:
                                      type: array
                                      prefixItems:
                                      - type: integer
                                      - type: string
                                      items: false
                                    sized:
                                      type: array
                                      prefixItems:
                                      - $ref: '#/components/schemas/Point'
                                      - type: number
                                        format: double
                                      minItems: 2
                                      maxItems: 2
                                    vertices:
                                      type: array
                                      items:
                                        type: array
                                        prefixItems:
                                        - type: integer
                                        - type: integer
                                        items: false
                                    open:
                                      type: array
                                      prefixItems:
                                      - type: integer
                                      items:
                                        type: string
                                    unlimited:
                                      type: array
                                      prefixItems:
                                      - type: integer
                                      minItems: 1
                components:
                  schemas:
                    Point:
                      type: object
                      properties:
                        x:
                          type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        RowType closedType = RowType.from(List.of(
                RowType.field("_col0", BIGINT),
                RowType.field("_col1", VARCHAR)));
        RowType sizedType = RowType.from(List.of(
                RowType.field("_col0", RowType.from(List.of(RowType.field("x", BIGINT)))),
                RowType.field("_col1", DOUBLE)));
        RowType vertexType = RowType.from(List.of(
                RowType.field("_col0", BIGINT),
                RowType.field("_col1", BIGINT)));
        List<OpenApiColumn> columns = spec.getTables().get("shapes");
        Assertions.assertThat(columns)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("closed", closedType),
                        Assertions.tuple("sized", sizedType),
                        Assertions.tuple("vertices", new ArrayType(vertexType)),
                        // elements after the declared ones can have other types, so such arrays hold the raw JSON value
                        Assertions.tuple("open", VARCHAR),
                        Assertions.tuple("unlimited", VARCHAR));
        Assertions.assertThat(columns.subList(3, 5))
                .allSatisfy(column -> Assertions.assertThat(JsonTrinoConverter.isJsonText(column.getSourceType())).isTrue());

        // tuples are read from and serialized to JSON arrays, and fields of elements missing from a shorter array are NULL
        ObjectMapper objectMapper = new ObjectMapper();
        OpenApiColumn sized = columns.get(1);
        SqlRow row = (SqlRow) JsonTrinoConverter.convert(objectMapper.readTree("[{\"x\": 1}, 2.5]"), sized.getType(), sized.getSourceType());
        Assertions.assertThat(objectMapper.writeValueAsString(JsonTrinoConverter.convertRow(row, sizedType, sized.getSourceType(), objectMapper)))
                .isEqualTo("[{\"x\":1},2.5]");
        OpenApiColumn closed = columns.getFirst();
        row = (SqlRow) JsonTrinoConverter.convert(objectMapper.readTree("[3]"), closed.getType(), closed.getSourceType());
        Assertions.assertThat(objectMapper.writeValueAsString(JsonTrinoConverter.convertRow(row, closedType, closed.getSourceType(), objectMapper)))
                .isEqualTo("[3,null]");
        Assertions.assertThatThrownBy(() -> JsonTrinoConverter.convert(objectMapper.readTree("{\"_col0\": 3}"), closed.getType(), closed.getSourceType()))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Cannot read a JSON OBJECT as row(\"_col0\" bigint, \"_col1\" varchar)");
    }

    @Test
    public void testConstAndEnumWithoutType()
    {
        String specContents =
                """
                openapi: 3.1.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /events:
                    get:
                      parameters:
                      - in: query
                        name: mode
                        schema:
                          const: fast
                      responses:
                        "200":
                          description: Events
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    kind:
                                      const: push
                                    version:
                                      const: 2
                                    ratio:
                                      const: 0.5
                                    enabled:
                                      const: true
                                    origin:
                                      const: {x: 1}
                                    state:
                                      enum: [open, closed]
                                    level:
                                      type: [string, "null"]
                                      enum: [low, high, null]
                                    code:
                                      enum: [1, a]
                                    label:
                                      enum: [a, 1]
                """;
        OpenApiSpec spec = parseSpec(specContents);

        List<OpenApiColumn> columns = spec.getTables().get("events");
        Assertions.assertThat(columns)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType)
                .containsExactly(
                        Assertions.tuple("kind", VARCHAR),
                        Assertions.tuple("version", BIGINT),
                        Assertions.tuple("ratio", createDecimalType(38, 10)),
                        Assertions.tuple("enabled", BOOLEAN),
                        Assertions.tuple("origin", VARCHAR),
                        Assertions.tuple("state", VARCHAR),
                        Assertions.tuple("level", VARCHAR),
                        // values of different types hold the raw JSON value
                        Assertions.tuple("code", VARCHAR),
                        Assertions.tuple("label", VARCHAR),
                        Assertions.tuple("mode", VARCHAR));
        Assertions.assertThat(columns)
                .filteredOn(column -> JsonTrinoConverter.isJsonText(column.getSourceType()))
                .extracting(OpenApiColumn::getName)
                .containsExactly("origin", "code", "label");
    }

    @Test
    public void testUnionsOfConstAndEnumValues()
    {
        String specContents =
                """
                openapi: 3.1.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /events:
                    get:
                      responses:
                        "200":
                          description: Events
                          content:
                            application/json:
                              schema:
                                type: array
                                items:
                                  type: object
                                  required:
                                  - state
                                  - kind
                                  properties:
                                    state:
                                      anyOf:
                                      - const: open
                                        type: string
                                      - const: closed
                                        type: string
                                    kind:
                                      oneOf:
                                      - const: push
                                      - const: pull
                                    priority:
                                      anyOf:
                                      - const: 1
                                        type: integer
                                      - const: 2
                                        type: integer
                                      - type: "null"
                                    level:
                                      anyOf:
                                      - enum: [low, medium]
                                      - enum: [high]
                                    ratio:
                                      anyOf:
                                      - const: 0.5
                                        type: number
                                        format: double
                                      - const: 1
                                        type: number
                                        format: double
                                    code:
                                      anyOf:
                                      - const: 1
                                      - const: a
                                    size:
                                      anyOf:
                                      - const: 1
                                        type: integer
                                      - type: string
                """;
        OpenApiSpec spec = parseSpec(specContents);

        List<OpenApiColumn> columns = spec.getTables().get("events");
        Assertions.assertThat(columns)
                .extracting(OpenApiColumn::getName, OpenApiColumn::getType, column -> column.getMetadata().isNullable())
                .containsExactly(
                        Assertions.tuple("state", VARCHAR, false),
                        Assertions.tuple("kind", VARCHAR, false),
                        Assertions.tuple("priority", BIGINT, true),
                        Assertions.tuple("level", VARCHAR, true),
                        Assertions.tuple("ratio", DOUBLE, true),
                        // values of different types, and alternatives that are not only allowed values, hold the raw JSON value
                        Assertions.tuple("code", VARCHAR, true),
                        Assertions.tuple("size", VARCHAR, true));
        Assertions.assertThat(columns)
                .filteredOn(column -> JsonTrinoConverter.isJsonText(column.getSourceType()))
                .extracting(OpenApiColumn::getName)
                .containsExactly("code", "size");
        Assertions.assertThat(columns.getFirst().getSourceType().getEnum()).isEqualTo(List.of("open", "closed"));
    }

    @Test
    public void getDatadogTablesWithMediaTypeParameters()
    {
        OpenApiSpec spec = DATADOG_SPEC.get();

        // usage and cost endpoints declare application/json;datetime-format=rfc3339
        Assertions.assertThat(spec.getTables()).containsKeys(
                "api_v2_usage_hourly_usage",
                "api_v2_usage_historical_cost",
                "api_v2_usage_projected_cost");
        Assertions.assertThat(spec.getTables().get("api_v2_usage_hourly_usage"))
                .extracting(OpenApiColumn::getName)
                .contains("data");
        Assertions.assertThat(spec.getResponseMediaType(new HttpPath(PathItem.HttpMethod.GET, "/api/v2/usage/hourly_usage")))
                .hasToString("application/json; datetime-format=rfc3339");
    }

    @Test
    public void getCloudflareScimTables()
    {
        OpenApiSpec spec = loadSpecFile("specs/cloudflare.json");

        Assertions.assertThat(spec.getTables()).containsKeys(
                "accounts_scim_v2__users",
                "accounts_scim_v2__groups",
                "accounts_scim_v2__schemas");
        Assertions.assertThat(spec.getTables().get("accounts_scim_v2__users"))
                .extracting(OpenApiColumn::getName)
                .contains("user_name", "emails");
        Assertions.assertThat(spec.getResponseMediaType(new HttpPath(PathItem.HttpMethod.GET, "/accounts/{account_id}/scim/v2/Users")))
                .hasToString("application/scim+json");
    }

    @Test
    public void testWildcardMediaType()
    {
        // springdoc declares */* by default
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /items:
                    get:
                      responses:
                        "200":
                          description: Items
                          content:
                            "*/*":
                              schema:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    id:
                                      type: integer
                    post:
                      requestBody:
                        content:
                          "*/*":
                            schema:
                              type: object
                              properties:
                                name:
                                  type: string
                      responses:
                        "200":
                          description: Created item
                          content:
                            "*/*":
                              schema:
                                type: object
                                properties:
                                  id:
                                    type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().get("items"))
                .extracting(OpenApiColumn::getName)
                .containsExactlyInAnyOrder("id", "name");
        Assertions.assertThat(spec.getResponseMediaType(new HttpPath(PathItem.HttpMethod.GET, "/items")))
                .hasToString("application/json; charset=utf-8");
        Assertions.assertThat(spec.getRequestMediaType(new HttpPath(PathItem.HttpMethod.POST, "/items")))
                .hasToString("application/json; charset=utf-8");
    }

    @Test
    public void testPreferredJsonMediaType()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /generic:
                    get:
                      responses:
                        "200":
                          description: Items
                          content:
                            "*/*":
                              schema:
                                $ref: "#/components/schemas/Wildcard"
                            application/vnd.items+json:
                              schema:
                                $ref: "#/components/schemas/Suffix"
                            text/csv:
                              schema:
                                type: string
                  /exact:
                    get:
                      responses:
                        "200":
                          description: Items
                          content:
                            application/vnd.items+json:
                              schema:
                                $ref: "#/components/schemas/Suffix"
                            application/json; charset=utf-8:
                              schema:
                                $ref: "#/components/schemas/Exact"
                components:
                  schemas:
                    Wildcard:
                      type: object
                      properties:
                        wildcard:
                          type: integer
                    Suffix:
                      type: object
                      properties:
                        suffix:
                          type: integer
                    Exact:
                      type: object
                      properties:
                        exact:
                          type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().get("generic"))
                .extracting(OpenApiColumn::getName)
                .containsExactly("suffix");
        Assertions.assertThat(spec.getResponseMediaType(new HttpPath(PathItem.HttpMethod.GET, "/generic")))
                .hasToString("application/vnd.items+json");
        Assertions.assertThat(spec.getTables().get("exact"))
                .extracting(OpenApiColumn::getName)
                .containsExactly("exact");
        Assertions.assertThat(spec.getResponseMediaType(new HttpPath(PathItem.HttpMethod.GET, "/exact")))
                .hasToString("application/json; charset=utf-8");
    }

    @Test
    public void testOtherMediaTypesAreIgnored()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /report:
                    get:
                      responses:
                        "200":
                          description: Report
                          content:
                            text/csv:
                              schema:
                                type: string
                            application/xml:
                              schema:
                                type: object
                                properties:
                                  id:
                                    type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables()).doesNotContainKey("report");
    }

    @Test
    public void testReadSuccessStatuses()
    {
        String specContents =
                """
                openapi: 3.0.0
                info:
                  title: test
                  version: 1.0
                paths:
                  /mirrored:
                    get:
                      responses:
                        "203":
                          description: Items from a mirror
                          content:
                            application/json:
                              schema:
                                $ref: "#/components/schemas/Item"
                  /search:
                    post:
                      x-trino:
                        sqlOperation: select
                      responses:
                        "201":
                          description: Search results
                          content:
                            application/json:
                              schema:
                                $ref: "#/components/schemas/Item"
                  /ranged:
                    get:
                      responses:
                        "2XX":
                          description: Items
                          content:
                            application/json:
                              schema:
                                $ref: "#/components/schemas/Item"
                  /created:
                    post:
                      responses:
                        "201":
                          description: Created item
                          content:
                            application/json:
                              schema:
                                $ref: "#/components/schemas/Item"
                  /errors:
                    get:
                      responses:
                        default:
                          description: Error
                          content:
                            application/json:
                              schema:
                                $ref: "#/components/schemas/Item"
                components:
                  schemas:
                    Item:
                      type: object
                      properties:
                        id:
                          type: integer
                """;
        OpenApiSpec spec = parseSpec(specContents);

        Assertions.assertThat(spec.getTables().keySet())
                .containsExactlyInAnyOrder("mirrored", "search", "ranged");
        Assertions.assertThat(spec.getTables().get("search"))
                .extracting(OpenApiColumn::getName)
                .containsExactly("id");
    }

    private static List<Tuple> rowFields(List<OpenApiColumn> columns, String name)
    {
        RowType rowType = (RowType) columns.stream()
                .filter(column -> column.getName().equals(name))
                .collect(onlyElement())
                .getType();
        return rowType.getFields().stream()
                .map(field -> Assertions.tuple(field.getName().orElseThrow(), field.getType()))
                .toList();
    }

    private OpenApiSpec loadSpecFile(String path)
    {
        OpenApiConfig config = new OpenApiConfig();
        config.setSpecLocation(path);
        return createSpec(config);
    }

    private OpenApiSpec loadSpec(String name)
    {
        OpenApiConfig config = new OpenApiConfig();
        URL specResource = requireNonNull(getClass().getClassLoader().getResource(name));
        config.setSpecLocation(specResource.getFile());
        return createSpec(config);
    }

    private OpenApiSpec parseSpec(String spec)
    {
        return parseSpec(spec, new TableMappingOptions(List.of(), false));
    }

    private OpenApiSpec parseSpec(String spec, TableMappingOptions tableMappingOptions)
    {
        ParseOptions parseOptions = new ParseOptions();
        parseOptions.setResolveFully(true);
        SwaggerParseResult result = new OpenAPIV3Parser().readContents(spec, null, parseOptions);
        if (result.getMessages() != null && !result.getMessages().isEmpty()) {
            throw new IllegalArgumentException("Failed to parse the OpenAPI spec: " + String.join(", ", result.getMessages()));
        }
        return new OpenApiSpec(result.getOpenAPI(), "test", tableMappingOptions);
    }
}
