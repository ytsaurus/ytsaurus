from libcpp.optional cimport optional
from libcpp.string cimport string
from libcpp.string_view cimport string_view


cdef extern from "google/protobuf/descriptor.pb.h" namespace "google::protobuf":
    cdef cppclass FileDescriptorProto:
        bint ParseFromString(const string&) except +


cdef extern from "google/protobuf/descriptor.h" namespace "google::protobuf":
    cdef cppclass Descriptor:
        pass

    cdef cppclass FileDescriptor:
        pass

    cdef cppclass DescriptorPool:
        const FileDescriptor* FindFileByName(const string&) except +
        const FileDescriptor* BuildFile(const FileDescriptorProto&) except +
        const Descriptor* FindMessageTypeByName(const string&) except +


cdef extern from "yt/yt/flow/library/cpp/flea_delta/codec.h" namespace "NYT::NFleaDelta" nogil:
    const size_t MaxValueSize

    cdef enum class EEncoderMode:
        Fast
        Compact

    cdef cppclass TEncoderOptions:
        TEncoderOptions()
        int MaxMatchProbes
        EEncoderMode Mode
        const Descriptor* Descriptor

    optional[string] ComputePatch(string_view, string_view, const TEncoderOptions&) except +ValueError
    string ApplyPatch(string_view, optional[string_view], size_t) except +ValueError


MAX_VALUE_SIZE = MaxValueSize
DEFAULT_MAX_MATCH_PROBES = TEncoderOptions().MaxMatchProbes


cdef class Schema:
    cdef DescriptorPool pool
    cdef const Descriptor* message

    def __cinit__(self, descriptor):
        self._add_file(descriptor.file)
        self.message = self.pool.FindMessageTypeByName(descriptor.full_name.encode())
        if self.message == NULL:
            raise ValueError(f"Unknown protobuf message {descriptor.full_name}")

    cdef void _add_file(self, file) except *:
        if self.pool.FindFileByName(file.name.encode()) != NULL:
            return
        for dependency in file.dependencies:
            self._add_file(dependency)
        cdef FileDescriptorProto proto
        if not proto.ParseFromString(file.serialized_pb) or self.pool.BuildFile(proto) == NULL:
            raise ValueError(f"Cannot load protobuf file {file.name}")


def compute_patch(
    bytes base not None, bytes value not None, mode, int max_match_probes, Schema schema,
):
    cdef TEncoderOptions options
    if mode == "fast":
        options.Mode = EEncoderMode.Fast
    elif mode == "compact":
        options.Mode = EEncoderMode.Compact
    else:
        raise ValueError("mode must be 'fast' or 'compact'")
    options.MaxMatchProbes = max_match_probes
    if schema is not None:
        options.Descriptor = schema.message

    cdef string_view base_view = string_view(base, len(base))
    cdef string_view value_view = string_view(value, len(value))
    cdef optional[string] patch
    with nogil:
        patch = ComputePatch(base_view, value_view, options)
    if patch.has_value():
        return patch.value()
    return None


def apply_patch(bytes base not None, bytes patch, size_t limit):
    cdef string_view base_view = string_view(base, len(base))
    cdef optional[string_view] patch_view
    if patch is not None:
        patch_view = string_view(patch, len(patch))
    cdef string result
    with nogil:
        result = ApplyPatch(base_view, patch_view, limit)
    return result
