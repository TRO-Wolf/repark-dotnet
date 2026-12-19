using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;
using ParquetSharp.Schema;
using QEngine.Iceberg;

namespace QEngine;

/// <summary>Iceberg identities belong to schema nodes, not flattened Parquet leaf ordinals.</summary>
internal sealed class IcebergParquetFieldMap
{
    internal sealed record Root(Field Field, int Column, int[] Columns);
    internal Dictionary<int, Root> Roots { get; } = new();
    private readonly HashSet<int> nested = [];
    private readonly Dictionary<int, SelectionNode> selections = new();
    private sealed record SelectionNode(Field Field, int[] Columns, SelectionNode[] Children);

    internal static IcebergParquetFieldMap Read(FileReader reader, IReadOnlyList<IcebergNameMapping>? nameMapping = null)
    {
        var result = new IcebergParquetFieldMap();
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        using var root = metadata.Schema.GroupNode;
        if (root.FieldCount != reader.Schema.FieldsList.Count)
            throw new InvalidDataException("Iceberg Parquet root fields disagree with the Arrow schema.");
        var ids = new HashSet<int>();
        var identities = new Dictionary<string, int>(StringComparer.Ordinal);
        bool mapped = nameMapping is { Count: > 0 };
        var names = new HashSet<string>(StringComparer.Ordinal);
        for (int i = 0; i < root.FieldCount; i++)
        {
            using var node = root.Field(i);
            var field = reader.Schema.GetFieldByIndex(i);
            if (node.Name != field.Name || !names.Add(field.Name))
                throw new InvalidDataException("Invalid or duplicate Iceberg Parquet root field name.");
            bool assigned = Visit(node, 0, false, nameMapping ?? [], "");
            if (!assigned) continue; // Unmapped legacy column skipped per Iceberg name-mapping rules.
            int column = reader.SchemaManifest.SchemaField(i).ColumnIndex;
            if ((node is PrimitiveNode) != (column >= 0))
                throw new InvalidDataException("Iceberg Parquet root and leaf mapping disagree.");
            var annotated = Annotate(node, field, "");
            int id = mapped ? identities[Path("", node.Name)] : node.FieldId;
            var manifest = reader.SchemaManifest.SchemaField(i);
            result.Roots.Add(id, new(annotated, column, ParquetScan.LeafColumns(manifest).ToArray()));
            result.selections.Add(id, SelectionTree(annotated, manifest));
        }
        return result;

        static bool IsVariantGroup(GroupNode group)
        {
            if (group.FieldCount != 2) return false;
            using var c0 = group.Field(0);
            using var c1 = group.Field(1);
            if (c0 is not PrimitiveNode p0 || c1 is not PrimitiveNode p1) return false;
            if (p0.PhysicalType != PhysicalType.ByteArray || p1.PhysicalType != PhysicalType.ByteArray) return false;
            if (p0.FieldId > 0 || p1.FieldId > 0) return false;
            return (p0.Name == "metadata" && p1.Name == "value") || (p0.Name == "value" && p1.Name == "metadata");
        }

        static bool IsThreeLevelListWrapper(GroupNode listGroup, Node child)
        {
            if (child is not GroupNode wrapper || wrapper.Repetition != Repetition.Repeated || wrapper.FieldCount != 1)
                return false;
            // Per Parquet LIST compatibility rules, a repeated single-field group named "array" or matching
            // a legacy 2-level struct element with explicit field IDs is treated as the element itself only when
            // the wrapper carries an explicit Iceberg field ID; standard 3-level wrappers have no field ID.
            return wrapper.FieldId <= 0;
        }

        bool Visit(Node node, int depth, bool wrapper, IReadOnlyList<IcebergNameMapping> scope, string parent, string? alias = null, bool listWrapper = false)
        {
            if (depth > 32) throw new NotSupportedException("Iceberg Parquet schema nesting exceeds the supported limit.");
            // LIST's repeated list group and MAP's repeated key_value group are
            // encoding wrappers, not Iceberg fields. Their children still need IDs.
            string path = mapped ? Path(parent, node.Name) : "";
            var mapping = wrapper ? null : node.FieldId > 0
                ? scope.SingleOrDefault(entry => entry.FieldId == node.FieldId)
                : scope.SingleOrDefault(entry => entry.Names.Contains(alias ?? node.Name, StringComparer.Ordinal));
            int id = node.FieldId > 0 ? node.FieldId : mapping?.FieldId ?? -1;
            if (!wrapper && id <= 0)
            {
                // Under schema.name-mapping.default, legacy Parquet columns not present in the mapping are ignored.
                if (mapped) return false;
                throw new InvalidDataException("Missing or duplicate Iceberg field ID.");
            }
            if (id > 0 && !ids.Add(id))
                throw new InvalidDataException("Missing or duplicate Iceberg field ID.");
            if (!wrapper && mapped) identities.Add(path, id);
            if (depth > 0 && id > 0) result.nested.Add(id);
            var children = wrapper ? scope : mapping?.Fields ?? [];
            if (node is not GroupNode group) return true;
            // Iceberg v3 VARIANT groups store ID-less (metadata, value) binary children under the variant field ID.
            if (!wrapper && IsVariantGroup(group)) return true;
            using var logical = group.LogicalType;
            bool isList = logical is ListLogicalType;
            bool isMap = logical is MapLogicalType;
            for (int child = 0; child < group.FieldCount; child++)
            {
                using var next = group.Field(child);
                bool encoding = false;
                string? childAlias = null;
                if (isList && group.FieldCount == 1)
                {
                    if (IsThreeLevelListWrapper(group, next))
                    {
                        encoding = true;
                    }
                    else if (next.Repetition == Repetition.Repeated)
                    {
                        // Legacy 2-level Parquet LIST: repeated child IS the element directly.
                        childAlias = "element";
                    }
                }
                else if (isMap && group.FieldCount == 1 && next is GroupNode && next.Repetition == Repetition.Repeated)
                {
                    encoding = true;
                }
                else if (wrapper)
                {
                    childAlias = listWrapper ? "element" : child == 0 ? "key" : "value";
                }
                Visit(next, depth + 1, encoding, children, path, childAlias, encoding && isList);
            }
            return true;
        }

        Field Annotate(Node node, Field field, string parent)
        {
            string path = mapped ? Path(parent, node.Name) : "";
            IArrowType type = field.DataType;
            if (node is GroupNode group)
            {
                if (type is StructType structure)
                {
                    if (IsVariantGroup(group))
                    {
                        // Variant group keeps its outer Iceberg field ID and raw ID-less (metadata, value) children.
                    }
                    else
                    {
                        if (group.FieldCount != structure.Fields.Count) throw Mismatch();
                        var children = new List<Field>(group.FieldCount);
                        for (int index = 0; index < group.FieldCount; index++)
                        {
                            using var child = group.Field(index);
                            var arrow = structure.Fields[index];
                            if (child.Name != arrow.Name) throw Mismatch();
                            string childPath = mapped ? Path(path, child.Name) : "";
                            if (mapped && child.FieldId <= 0 && !identities.ContainsKey(childPath))
                                children.Add(arrow); // Unmapped legacy struct child retained without field ID.
                            else
                                children.Add(Annotate(child, arrow, path));
                        }
                        type = new StructType(children);
                    }
                }
                else if (type is MapType map)
                {
                    using var wrapper = CollectionWrapper(group, 2);
                    using var key = wrapper.Field(0);
                    using var value = wrapper.Field(1);
                    if (key.Repetition != Repetition.Required || map.KeyField.IsNullable)
                        throw new InvalidDataException("Iceberg map keys must be required.");
                    type = new MapType(Annotate(key, map.KeyField, Path(path, wrapper.Name)), Annotate(value, map.ValueField, Path(path, wrapper.Name)), map.KeySorted);
                }
                else if (type is ListType list)
                {
                    var (element, elemParent) = ListElementNode(group, path);
                    using (element)
                        type = new ListType(Annotate(element, list.ValueField, elemParent));
                }
                else if (type is LargeListType largeList)
                {
                    var (element, elemParent) = ListElementNode(group, path);
                    using (element)
                        type = new LargeListType(Annotate(element, largeList.ValueField, elemParent));
                }
                else if (type is FixedSizeListType fixedList)
                {
                    var (element, elemParent) = ListElementNode(group, path);
                    using (element)
                        type = new FixedSizeListType(Annotate(element, fixedList.ValueField, elemParent), fixedList.ListSize);
                }
            }
            var metadata = field.Metadata?.ToDictionary(pair => pair.Key, pair => pair.Value) ?? new Dictionary<string, string>();
            metadata["PARQUET:field_id"] = (mapped ? identities[path] : node.FieldId).ToString(System.Globalization.CultureInfo.InvariantCulture);
            return new(field.Name, type, field.IsNullable, metadata);
        }

        (Node Element, string ParentPath) ListElementNode(GroupNode group, string parentPath)
        {
            if (group.FieldCount != 1) throw Mismatch();
            var child = group.Field(0);
            if (IsThreeLevelListWrapper(group, child))
            {
                using (child)
                {
                    var wrapper = (GroupNode)child;
                    return (wrapper.Field(0), Path(parentPath, wrapper.Name));
                }
            }
            if (child.Repetition == Repetition.Repeated)
                return (child, parentPath);
            child.Dispose();
            throw Mismatch();
        }

        string Path(string parent, string name) => mapped ? parent + "/" + name.Length + ":" + name : "";

        static GroupNode CollectionWrapper(GroupNode group, int count)
        {
            if (group.FieldCount != 1) throw Mismatch();
            var child = group.Field(0);
            if (child is GroupNode wrapper && wrapper.Repetition == Repetition.Repeated && wrapper.FieldCount == count)
                return wrapper;
            child.Dispose();
            throw Mismatch();
        }

        static InvalidDataException Mismatch() => new("Iceberg Parquet nested fields disagree with the Arrow schema.");

        static SelectionNode SelectionTree(Field field, SchemaField manifest)
        {
            var children = System.Array.Empty<SelectionNode>();
            if (field.DataType is StructType structure)
            {
                var physical = manifest.Children.ToArray();
                if (physical.Length != structure.Fields.Count) throw Mismatch();
                children = structure.Fields.Select((child, index) => SelectionTree(child, physical[index])).ToArray();
            }
            else if (field.DataType is ListType list)
                children = [SelectionTree(list.ValueField, manifest.Children.Single())];
            else if (field.DataType is LargeListType large)
                children = [SelectionTree(large.ValueField, manifest.Children.Single())];
            else if (field.DataType is FixedSizeListType fixedList)
                children = [SelectionTree(fixedList.ValueField, manifest.Children.Single())];
            else if (field.DataType is MapType map)
            {
                var entries = manifest.Children.Single().Children.ToArray();
                if (entries.Length != 2) throw Mismatch();
                children = [SelectionTree(map.KeyField, entries[0]), SelectionTree(map.ValueField, entries[1])];
            }
            return new(field, ParquetScan.LeafColumns(manifest).ToArray(), children);
        }
    }

    // Keep Roots complete: hierarchy validation must see even siblings which are
    // not decoded. Both sparse transfers and native readers use this same tree.
    internal Root SelectRoot(int id, IReadOnlySet<int>? selectedFieldIds)
    {
        var root = Roots[id];
        if (selectedFieldIds is null || !selectedFieldIds.Contains(id))
            return root;
        var selected = Select(selections[id]);
        return new(selected.Field, root.Column, selected.Columns);

        SelectionNode Select(SelectionNode node)
        {
            if (node.Field.DataType is ListType or LargeListType or FixedSizeListType or MapType)
                return WithChildren(node, node.Children.Select(Select).ToArray());
            if (node.Field.DataType is not StructType) return node;
            // VARIANT groups have ID-less (metadata, value) children; always keep the whole group intact.
            if (node.Children.Length > 0 && node.Children.All(c => c.Field.Metadata is null || !c.Field.Metadata.ContainsKey("PARQUET:field_id")))
                return node;
            var children = node.Children.Where(child => child.Field.Metadata is not null &&
                child.Field.Metadata.TryGetValue("PARQUET:field_id", out var raw) &&
                int.TryParse(raw, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int cid) &&
                selectedFieldIds.Contains(cid)).Select(Select).ToArray();
            // A newly added optional child still needs its existing parent's
            // definition levels. One witness also retains every ancestor's nulls.
            if (children.Length == 0) return Witness(node) ?? CollectionWitness(node) ?? throw new InvalidDataException(
                "Iceberg struct validity requires a physical descendant.");
            return WithChildren(node, children);
        }

        static SelectionNode? Witness(SelectionNode node)
        {
            if (node.Field.DataType is not StructType)
                return node.Columns.Length == 1 && node.Field.DataType is not ListType and not LargeListType
                    and not FixedSizeListType and not MapType ? node : null;
            foreach (var child in node.Children)
                if (Witness(child) is { } witness) return WithChildren(node, [witness]);
            return null;
        }

        static SelectionNode? CollectionWitness(SelectionNode node)
        {
            // A complete collection also carries its parent's definition levels.
            // Keep every collection leaf so its encoding remains independently readable.
            if (node.Field.DataType is not StructType) return node.Columns.Length > 0 ? node : null;
            var collection = node.Children.Select(CollectionWitness).Where(child => child is not null)
                .MinBy(child => child!.Columns.Length);
            return collection is null ? null : WithChildren(node, [collection]);
        }

        static SelectionNode WithChildren(SelectionNode node, SelectionNode[] children) => new(
            new Field(node.Field.Name, node.Field.DataType switch
            {
                ListType => new ListType(children[0].Field),
                LargeListType => new LargeListType(children[0].Field),
                FixedSizeListType list => new FixedSizeListType(children[0].Field, list.ListSize),
                MapType map => new MapType(children[0].Field, children[1].Field, map.KeySorted),
                _ => new StructType(children.Select(child => child.Field).ToArray())
            },
                node.Field.IsNullable, node.Field.Metadata), children.SelectMany(child => child.Columns).ToArray(), children);
    }

    internal void ValidateSelection(IEnumerable<int> requiredIds)
    {
        foreach (int id in requiredIds)
            if (nested.Contains(id))
                throw new NotSupportedException("Nested Iceberg field IDs cannot be selected as roots.");
    }
}
