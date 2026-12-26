//go:build windows

package stream

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/ljyloi/lanparty/pkg/protocol"
	"golang.org/x/sys/windows"
)

var (
	modMFPlat = windows.NewLazySystemDLL("mfplat.dll")

	procMFStartup            = modMFPlat.NewProc("MFStartup")
	procMFShutdown           = modMFPlat.NewProc("MFShutdown")
	procMFTEnumEx            = modMFPlat.NewProc("MFTEnumEx")
	procMFCreateMediaType    = modMFPlat.NewProc("MFCreateMediaType")
	procMFCreateSample       = modMFPlat.NewProc("MFCreateSample")
	procMFCreateMemoryBuffer = modMFPlat.NewProc("MFCreateMemoryBuffer")
)

const (
	mfVersion                   = 0x00020070 // MF_VERSION (Win7+)
	mfStartupNoSocket           = 0x00000001
	mftEnumFlagSyncMFT          = 0x00000001
	mftEnumFlagAsyncMFT         = 0x00000002
	mftEnumFlagHardware         = 0x00000004
	mftEnumFlagSortAndFilter    = 0x00000040
	mftMessageNotifyBeginStream = 0x10000000
	mftMessageNotifyStartStream = 0x10000003
	mftMessageCommandDrain      = 0x00000001
	mftMessageNotifyEndOfStream = 0x10000002
	mftOutputProvidesSamples    = 0x00000100
	mftOutputCanProvideSamples  = 0x00000200
	mfETransformNeedMoreInput   = 0xC00D6D72
	mfETransformStreamChange    = 0xC00D6D61
	mfENoEventsAvailable        = 0xC00D3E80
	mfEventFlagNoWait           = 0x00000001
	meTransformNeedInput        = 601 // METransformNeedInput (METransformUnknown = 600)
	meTransformHaveOutput       = 602 // METransformHaveOutput
	vtBool                      = 11
	vtUI4                       = 19
	avEncRateControlCBR         = 0
	eAVEncH264VProfileMain      = 77
	eAVEncH264VProfileHigh      = 100
	eAVEncH264VLevel41          = 41
	eAVEncH264VLevel42          = 42
	eAVEncH264VLevel51          = 51
	eAVEncH265VProfileMain4208  = 1
	eAVEncH265VLevel41          = 123
	eAVEncH265VLevel5           = 150
)

type mftRegisterTypeInfo struct {
	GuidMajorType windows.GUID
	GuidSubtype   windows.GUID
}

type mftOutputStreamInfo struct {
	DwFlags     uint32
	CbSize      uint32
	CbAlignment uint32
}

type mftOutputDataBuffer struct {
	DwStreamID uint32
	_          uint32
	PSample    uintptr
	DwStatus   uint32
	_          uint32
	PEvents    uintptr
}

type winVariant struct {
	Vt       uint16
	Reserved [3]uint16
	Val      uint64
	Pad      uint64
}

var (
	mftCategoryVideoEncoder = windows.GUID{Data1: 0xf79eac7d, Data2: 0xe545, Data3: 0x4387, Data4: [8]byte{0xbd, 0xee, 0xd6, 0x47, 0xd7, 0xbd, 0xe4, 0x2a}}
	mfMediaTypeVideo        = windows.GUID{Data1: 0x73646976, Data2: 0x0000, Data3: 0x0010, Data4: [8]byte{0x80, 0x00, 0x00, 0xaa, 0x00, 0x38, 0x9b, 0x71}}
	mfVideoFormatNV12       = windows.GUID{Data1: 0x3231564e, Data2: 0x0000, Data3: 0x0010, Data4: [8]byte{0x80, 0x00, 0x00, 0xaa, 0x00, 0x38, 0x9b, 0x71}}
	mfVideoFormatH264       = windows.GUID{Data1: 0x34363248, Data2: 0x0000, Data3: 0x0010, Data4: [8]byte{0x80, 0x00, 0x00, 0xaa, 0x00, 0x38, 0x9b, 0x71}}
	mfVideoFormatHEVC       = windows.GUID{Data1: 0x43564548, Data2: 0x0000, Data3: 0x0010, Data4: [8]byte{0x80, 0x00, 0x00, 0xaa, 0x00, 0x38, 0x9b, 0x71}}
	mfVideoFormatAV1        = windows.GUID{Data1: 0x31305641, Data2: 0x0000, Data3: 0x0010, Data4: [8]byte{0x80, 0x00, 0x00, 0xaa, 0x00, 0x38, 0x9b, 0x71}}

	mfMTMajorType               = windows.GUID{Data1: 0x48eba18e, Data2: 0xf8c9, Data3: 0x4687, Data4: [8]byte{0xbf, 0x11, 0x0a, 0x74, 0xc9, 0xf9, 0x6a, 0x8f}}
	mfMTSubtype                 = windows.GUID{Data1: 0xf7e34c9a, Data2: 0x42e8, Data3: 0x4714, Data4: [8]byte{0xb7, 0x4b, 0xcb, 0x29, 0xd7, 0x2c, 0x35, 0xe5}}
	mfMTAvgBitrate              = windows.GUID{Data1: 0x20332624, Data2: 0xfb0d, Data3: 0x4d9e, Data4: [8]byte{0xbd, 0x0d, 0xcb, 0xf6, 0x78, 0x6c, 0x10, 0x2e}}
	mfMTInterlaceMode           = windows.GUID{Data1: 0xe2724bb8, Data2: 0xe676, Data3: 0x4806, Data4: [8]byte{0xb4, 0xb2, 0xa8, 0xd6, 0xef, 0xb4, 0x4c, 0xcd}}
	mfMTFrameSize               = windows.GUID{Data1: 0x1652c33d, Data2: 0xd6b2, Data3: 0x4012, Data4: [8]byte{0xb8, 0x34, 0x72, 0x03, 0x08, 0x49, 0xa3, 0x7d}}
	mfMTFrameRate               = windows.GUID{Data1: 0xc459a2e8, Data2: 0x3d2c, Data3: 0x4e44, Data4: [8]byte{0xb1, 0x32, 0xfe, 0xe5, 0x15, 0x6c, 0x7b, 0xb0}}
	mfMTPixelAspectRatio        = windows.GUID{Data1: 0xc6376a1e, Data2: 0x8d0a, Data3: 0x4027, Data4: [8]byte{0xbe, 0x45, 0x6d, 0x9a, 0x0a, 0xd3, 0x9b, 0xb6}}
	mfMTDefaultStride           = windows.GUID{Data1: 0x644b4e48, Data2: 0x1e02, Data3: 0x4516, Data4: [8]byte{0xb0, 0xeb, 0xc0, 0x1c, 0xa9, 0xd4, 0x9a, 0xc6}}
	mfMTSampleSize              = windows.GUID{Data1: 0xdad3ab78, Data2: 0x1990, Data3: 0x408b, Data4: [8]byte{0xbc, 0xe2, 0xeb, 0xa6, 0x73, 0xda, 0xcc, 0x10}}
	mfMTFixedSizeSamples        = windows.GUID{Data1: 0xb8ebefaf, Data2: 0xb718, Data3: 0x4e04, Data4: [8]byte{0xb0, 0xa9, 0x11, 0x67, 0x75, 0xe3, 0x32, 0x1b}}
	mfMTAllSamplesIndependent   = windows.GUID{Data1: 0xc9173739, Data2: 0x5e56, Data3: 0x461c, Data4: [8]byte{0xb7, 0x13, 0x46, 0xfb, 0x99, 0x5c, 0xb9, 0x5f}}
	mfMTMPEG2Profile            = windows.GUID{Data1: 0xad76a80b, Data2: 0x2d5c, Data3: 0x4e0b, Data4: [8]byte{0xb3, 0x75, 0x64, 0xe5, 0x20, 0x13, 0x70, 0x36}}
	mfMTMPEG2Level              = windows.GUID{Data1: 0x96f66574, Data2: 0x11c5, Data3: 0x4015, Data4: [8]byte{0x86, 0x66, 0xbf, 0xf5, 0x16, 0x43, 0x6d, 0xa7}}
	mfTransformAsync            = windows.GUID{Data1: 0xf81a699a, Data2: 0x649a, Data3: 0x497d, Data4: [8]byte{0x8c, 0x73, 0x29, 0xf8, 0xfe, 0xd6, 0xad, 0x7a}}
	mfTransformUnlock           = windows.GUID{Data1: 0xe5666d6b, Data2: 0x3422, Data3: 0x4eb6, Data4: [8]byte{0xa4, 0x21, 0xda, 0x7d, 0xb1, 0xf8, 0xe2, 0x07}}
	mfMFTFriendlyName           = windows.GUID{Data1: 0x314ffbae, Data2: 0x5b41, Data3: 0x4c95, Data4: [8]byte{0x9c, 0x19, 0x4e, 0x7d, 0x58, 0x6f, 0xac, 0xe3}}
	mfSampleExtensionCleanPoint = windows.GUID{Data1: 0x9cdf01d9, Data2: 0xa0f0, Data3: 0x43ba, Data4: [8]byte{0xb0, 0x77, 0xea, 0xa0, 0x6c, 0xbd, 0x72, 0x8a}}

	iidIMFTransform           = windows.GUID{Data1: 0xbf94c121, Data2: 0x5b05, Data3: 0x4e6f, Data4: [8]byte{0x80, 0x00, 0xba, 0x59, 0x89, 0x61, 0x41, 0x4d}}
	iidIMFMediaEventGenerator = windows.GUID{Data1: 0x2cd0bd52, Data2: 0xbcd5, Data3: 0x4b89, Data4: [8]byte{0xb6, 0x2c, 0xea, 0xdc, 0x0c, 0x03, 0x1e, 0x7d}}
	iidICodecAPI              = windows.GUID{Data1: 0x901db4c7, Data2: 0x31ce, Data3: 0x41a2, Data4: [8]byte{0x85, 0xdc, 0x8f, 0xa0, 0xbf, 0x41, 0xb8, 0xda}}
	iidIMFShutdown            = windows.GUID{Data1: 0x97ec2ea4, Data2: 0x0dc0, Data3: 0x4672, Data4: [8]byte{0x95, 0x76, 0x26, 0x7d, 0x62, 0x37, 0x51, 0x75}}

	codecAPILowLatencyMode  = windows.GUID{Data1: 0x9c27891a, Data2: 0xed7a, Data3: 0x40e1, Data4: [8]byte{0x88, 0xe8, 0xb2, 0x27, 0x27, 0xa0, 0x24, 0xee}}
	codecAPIRateControlMode = windows.GUID{Data1: 0x1c0608e9, Data2: 0x370c, Data3: 0x4710, Data4: [8]byte{0x8a, 0x58, 0xcb, 0x61, 0x81, 0xc8, 0x02, 0x21}}
	codecAPIMeanBitRate     = windows.GUID{Data1: 0xf7222374, Data2: 0x2144, Data3: 0x4815, Data4: [8]byte{0xb5, 0x50, 0xa3, 0x7f, 0x8e, 0x12, 0xee, 0x52}}
	codecAPIMaxBitRate      = windows.GUID{Data1: 0x9651eae4, Data2: 0x39b9, Data3: 0x4ebf, Data4: [8]byte{0x85, 0xef, 0xd7, 0xf4, 0x44, 0xec, 0x74, 0x65}}
	codecAPIBufferSize      = windows.GUID{Data1: 0x0db96574, Data2: 0xb6a4, Data3: 0x4c8b, Data4: [8]byte{0x81, 0x06, 0x37, 0x73, 0xde, 0x03, 0x10, 0xcd}}
	codecAPIGOPSize         = windows.GUID{Data1: 0x95f31b26, Data2: 0x95a4, Data3: 0x41aa, Data4: [8]byte{0x93, 0x03, 0x24, 0x6a, 0x7f, 0xc6, 0xee, 0xf1}}
	codecAPIBPictureCount   = windows.GUID{Data1: 0x8d390aac, Data2: 0xdc5c, Data3: 0x4200, Data4: [8]byte{0xb5, 0x7f, 0x81, 0x4d, 0x04, 0xba, 0xba, 0xb2}}
	codecAPIForceKeyFrame   = windows.GUID{Data1: 0x398c1b98, Data2: 0x8353, Data3: 0x475a, Data4: [8]byte{0x9e, 0xf2, 0x8f, 0x26, 0x5d, 0x26, 0x03, 0x45}}
)

var (
	mfInitMu sync.Mutex
	mfRefCnt int
)

func mfEnsureStartup() error {
	mfInitMu.Lock()
	defer mfInitMu.Unlock()
	if mfRefCnt == 0 {
		hr, _, _ := procMFStartup.Call(mfVersion, mfStartupNoSocket)
		if int32(hr) < 0 {
			return fmt.Errorf("MFStartup failed: 0x%08x", uint32(hr))
		}
	}
	mfRefCnt++
	return nil
}

func mfReleaseStartup() {
	mfInitMu.Lock()
	defer mfInitMu.Unlock()
	if mfRefCnt > 0 {
		mfRefCnt--
		if mfRefCnt == 0 {
			_, _, _ = procMFShutdown.Call()
		}
	}
}

func mfShutdownTransform(mft uintptr) {
	if mft == 0 {
		return
	}
	if sd, err := comQueryInterface(mft, &iidIMFShutdown); err == nil && sd != 0 {
		// IMFShutdown::Shutdown = vtable slot 3
		comVtblCall(sd, 3)
		comRelease(sd)
	}
}

func packUint64HiLo(hi, lo uint32) uint64 {
	return (uint64(hi) << 32) | uint64(lo)
}

func mfAttrSetGUID(attr uintptr, key *windows.GUID, val *windows.GUID) error {
	hr := comVtblCall(attr, 24, uintptr(unsafe.Pointer(key)), uintptr(unsafe.Pointer(val)))
	if int32(hr) < 0 {
		return fmt.Errorf("SetGUID failed: 0x%08x", uint32(hr))
	}
	return nil
}

func mfAttrSetUINT32(attr uintptr, key *windows.GUID, val uint32) error {
	hr := comVtblCall(attr, 21, uintptr(unsafe.Pointer(key)), uintptr(val))
	if int32(hr) < 0 {
		return fmt.Errorf("SetUINT32 failed: 0x%08x", uint32(hr))
	}
	return nil
}

func mfAttrSetUINT64(attr uintptr, key *windows.GUID, val uint64) error {
	hr := comVtblCall(attr, 22, uintptr(unsafe.Pointer(key)), uintptr(val))
	if int32(hr) < 0 {
		return fmt.Errorf("SetUINT64 failed: 0x%08x", uint32(hr))
	}
	return nil
}

func mfAttrGetUINT32(attr uintptr, key *windows.GUID) (uint32, bool) {
	var val uint32
	hr := comVtblCall(attr, 7, uintptr(unsafe.Pointer(key)), uintptr(unsafe.Pointer(&val)))
	return val, int32(hr) >= 0
}

func mfAttrGetFriendlyName(attr uintptr) string {
	var strPtr uintptr
	var length uint32
	// IMFAttributes::GetAllocatedString = vtable slot 13
	hr := comVtblCall(attr, 13, uintptr(unsafe.Pointer(&mfMFTFriendlyName)), uintptr(unsafe.Pointer(&strPtr)), uintptr(unsafe.Pointer(&length)))
	if int32(hr) < 0 || strPtr == 0 {
		return ""
	}
	defer procCoTaskMemFree.Call(strPtr)
	slice := unsafe.Slice((*uint16)(cPtr(strPtr)), length+1)
	return syscall.UTF16ToString(slice)
}

func codecAPISetUI4(codecAPI uintptr, key *windows.GUID, val uint32) {
	if codecAPI == 0 {
		return
	}
	v := winVariant{Vt: vtUI4, Val: uint64(val)}
	comVtblCall(codecAPI, 9, uintptr(unsafe.Pointer(key)), uintptr(unsafe.Pointer(&v)))
}

func codecAPISetBool(codecAPI uintptr, key *windows.GUID, val bool) {
	if codecAPI == 0 {
		return
	}
	var b uint64
	if val {
		b = 0xFFFF // VARIANT_TRUE
	}
	v := winVariant{Vt: vtBool, Val: b}
	comVtblCall(codecAPI, 9, uintptr(unsafe.Pointer(key)), uintptr(unsafe.Pointer(&v)))
}

// probeWindowsVideoEncoders discovers all available Windows Media Foundation hardware encoders
// in preference order (AV1 > HEVC > H.264), falling back to built-in Microsoft H.264 MFT.
func probeWindowsVideoEncoders() (codecs []protocol.StreamCodec, primaryName string, isHardware bool) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	hrCo, _, _ := procCoInitializeEx.Call(0, coinitMultithreaded)
	if hrCo == 0 || hrCo == 1 {
		defer procCoUninitialize.Call()
	}
	if err := mfEnsureStartup(); err != nil {
		return []protocol.StreamCodec{protocol.StreamCodecH264, protocol.StreamCodecSynthetic}, "", false
	}
	defer mfReleaseStartup()

	inInfo := mftRegisterTypeInfo{GuidMajorType: mfMediaTypeVideo, GuidSubtype: mfVideoFormatNV12}
	// Match strictly GPU hardware MFTs (NVENC/QSV/AMF) so software Store extensions (e.g. SW AV1) are never reported as HW.
	hwFlags := uint32(mftEnumFlagHardware | mftEnumFlagSortAndFilter)

	candidates := []struct {
		codec   protocol.StreamCodec
		subtype windows.GUID
	}{
		{protocol.StreamCodecAV1, mfVideoFormatAV1},
		{protocol.StreamCodecHEVC, mfVideoFormatHEVC},
		{protocol.StreamCodecH264, mfVideoFormatH264},
	}

	var foundH264 bool
	for _, c := range candidates {
		outInfo := mftRegisterTypeInfo{GuidMajorType: mfMediaTypeVideo, GuidSubtype: c.subtype}
		if n := firstMFTName(hwFlags, &inInfo, &outInfo); n != "" {
			codecs = append(codecs, c.codec)
			if primaryName == "" {
				primaryName = n
				isHardware = true
			}
			if c.codec == protocol.StreamCodecH264 {
				foundH264 = true
			}
		}
	}

	if !foundH264 {
		outH264 := mftRegisterTypeInfo{GuidMajorType: mfMediaTypeVideo, GuidSubtype: mfVideoFormatH264}
		if n := firstMFTName(mftEnumFlagSyncMFT|mftEnumFlagSortAndFilter, &inInfo, &outH264); n != "" && primaryName == "" {
			primaryName = n
		}
		codecs = append(codecs, protocol.StreamCodecH264)
	}
	codecs = append(codecs, protocol.StreamCodecSynthetic)
	return codecs, primaryName, isHardware
}

func mfSubtypeForCodec(codec protocol.StreamCodec) windows.GUID {
	switch codec {
	case protocol.StreamCodecAV1:
		return mfVideoFormatAV1
	case protocol.StreamCodecHEVC:
		return mfVideoFormatHEVC
	default:
		return mfVideoFormatH264
	}
}

func firstMFTName(flags uint32, inInfo, outInfo *mftRegisterTypeInfo) string {
	var ppActivate uintptr
	var count uint32
	hr, _, _ := procMFTEnumEx.Call(
		uintptr(unsafe.Pointer(&mftCategoryVideoEncoder)),
		uintptr(flags),
		uintptr(unsafe.Pointer(inInfo)),
		uintptr(unsafe.Pointer(outInfo)),
		uintptr(unsafe.Pointer(&ppActivate)),
		uintptr(unsafe.Pointer(&count)),
	)
	if int32(hr) < 0 || count == 0 || ppActivate == 0 {
		return ""
	}
	activates := unsafe.Slice((*uintptr)(cPtr(ppActivate)), count)
	name := mfAttrGetFriendlyName(activates[0])
	for _, a := range activates {
		comRelease(a)
	}
	_, _, _ = procCoTaskMemFree.Call(ppActivate)
	return name
}

// winMFH264Encoder wraps a Windows Media Foundation IMFTransform video encoder supporting
// AV1, HEVC (H.265), and H.264 (Hardware NVENC/QSV/AMF preferred, Microsoft H.264 MFT fallback)
// with zero-B-frame low-latency CBR and hot bitrate updates.
type winMFH264Encoder struct {
	mu               sync.Mutex
	codec            protocol.StreamCodec
	mft              uintptr
	codecAPI         uintptr
	eventGen         uintptr
	isAsync          bool
	isHardware       bool
	encoderName      string
	providesOut      bool
	outBufSize       uint32
	width            int
	height           int
	fps              int
	bitrateKbps      int
	pendingInputReqs int
	closed           bool
	paramCache       H264ParamCache
	hevcCache        HEVCParamCache
	av1Cache         AV1ParamCache
}

func newWinMFVideoEncoder(codec protocol.StreamCodec, width, height, fps, bitrateKbps int) (*winMFH264Encoder, error) {
	if codec != protocol.StreamCodecAV1 && codec != protocol.StreamCodecHEVC {
		codec = protocol.StreamCodecH264
	}
	width &= ^1
	height &= ^1
	if width < 64 || height < 64 {
		return nil, errors.New("invalid video encoder dimensions")
	}
	if fps <= 0 {
		fps = 30
	}
	if bitrateKbps <= 0 {
		bitrateKbps = 3000
	}
	if err := mfEnsureStartup(); err != nil {
		return nil, err
	}

	inInfo := mftRegisterTypeInfo{GuidMajorType: mfMediaTypeVideo, GuidSubtype: mfVideoFormatNV12}
	hwFlags := uint32(mftEnumFlagHardware | mftEnumFlagSortAndFilter)

	// Try requested codec on hardware MFT first; if AV1/HEVC hardware fails, degrade cleanly to H.264.
	outInfo := mftRegisterTypeInfo{GuidMajorType: mfMediaTypeVideo, GuidSubtype: mfSubtypeForCodec(codec)}
	enc, err := openMFVideoWithFlags(codec, hwFlags, true, &inInfo, &outInfo, width, height, fps, bitrateKbps)
	if err != nil && codec != protocol.StreamCodecH264 {
		h264Out := mftRegisterTypeInfo{GuidMajorType: mfMediaTypeVideo, GuidSubtype: mfVideoFormatH264}
		enc, err = openMFVideoWithFlags(protocol.StreamCodecH264, hwFlags, true, &inInfo, &h264Out, width, height, fps, bitrateKbps)
	}
	if err != nil {
		h264Out := mftRegisterTypeInfo{GuidMajorType: mfMediaTypeVideo, GuidSubtype: mfVideoFormatH264}
		enc, err = openMFVideoWithFlags(protocol.StreamCodecH264, mftEnumFlagSyncMFT|mftEnumFlagSortAndFilter, false, &inInfo, &h264Out, width, height, fps, bitrateKbps)
	}
	if err != nil {
		mfReleaseStartup()
		return nil, err
	}
	return enc, nil
}

func openMFVideoWithFlags(codec protocol.StreamCodec, flags uint32, hw bool, inInfo, outInfo *mftRegisterTypeInfo, width, height, fps, bitrateKbps int) (*winMFH264Encoder, error) {
	var ppActivate uintptr
	var count uint32
	hr, _, _ := procMFTEnumEx.Call(
		uintptr(unsafe.Pointer(&mftCategoryVideoEncoder)),
		uintptr(flags),
		uintptr(unsafe.Pointer(inInfo)),
		uintptr(unsafe.Pointer(outInfo)),
		uintptr(unsafe.Pointer(&ppActivate)),
		uintptr(unsafe.Pointer(&count)),
	)
	if int32(hr) < 0 || count == 0 || ppActivate == 0 {
		return nil, fmt.Errorf("MFTEnumEx found no %s encoder (flags=0x%x hr=0x%08x)", codec, flags, uint32(hr))
	}
	activates := unsafe.Slice((*uintptr)(cPtr(ppActivate)), count)
	defer func() {
		for _, a := range activates {
			comRelease(a)
		}
		_, _, _ = procCoTaskMemFree.Call(ppActivate)
	}()

	var lastErr error
	for _, act := range activates {
		name := mfAttrGetFriendlyName(act)
		var mft uintptr
		hrAct := comVtblCall(act, 33, uintptr(unsafe.Pointer(&iidIMFTransform)), uintptr(unsafe.Pointer(&mft)))
		if int32(hrAct) < 0 || mft == 0 {
			lastErr = fmt.Errorf("ActivateObject(%s) failed: 0x%08x", name, uint32(hrAct))
			continue
		}
		enc, err := configureMFVideoTransform(codec, mft, name, hw, width, height, fps, bitrateKbps)
		if err != nil {
			mfShutdownTransform(mft)
			comRelease(mft)
			lastErr = fmt.Errorf("configure(%s/%s): %w", codec, name, err)
			continue
		}
		return enc, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no usable Media Foundation %s encoder", codec)
	}
	return nil, lastErr
}

func configureMFVideoTransform(codec protocol.StreamCodec, mft uintptr, name string, hw bool, width, height, fps, bitrateKbps int) (*winMFH264Encoder, error) {
	// Check if this is an Async Hardware MFT and unlock it if required.
	isAsync := false
	var attr uintptr
	if int32(comVtblCall(mft, 8, uintptr(unsafe.Pointer(&attr)))) >= 0 && attr != 0 {
		if v, ok := mfAttrGetUINT32(attr, &mfTransformAsync); ok && v != 0 {
			isAsync = true
			_ = mfAttrSetUINT32(attr, &mfTransformUnlock, 1)
		}
		comRelease(attr)
	}

	var eventGen uintptr
	if isAsync {
		var err error
		eventGen, err = comQueryInterface(mft, &iidIMFMediaEventGenerator)
		if err != nil {
			return nil, err
		}
	}

	codecAPI, _ := comQueryInterface(mft, &iidICodecAPI)
	applyLowLatencyCodecAPI := func() {
		if codecAPI == 0 {
			return
		}
		meanBps := uint32(bitrateKbps * 1000)
		maxBps := uint32(bitrateKbps * 1150) // cap overshoot cleanly while letting IDRs breathe
		vbvBytes := uint32((bitrateKbps * 1000 / 8) / 3)
		if vbvBytes < 48*1024 {
			vbvBytes = 48 * 1024
		}
		codecAPISetBool(codecAPI, &codecAPILowLatencyMode, true)
		codecAPISetUI4(codecAPI, &codecAPIRateControlMode, avEncRateControlCBR)
		codecAPISetUI4(codecAPI, &codecAPIMeanBitRate, meanBps)
		codecAPISetUI4(codecAPI, &codecAPIMaxBitRate, maxBps)
		codecAPISetUI4(codecAPI, &codecAPIBufferSize, vbvBytes)
		codecAPISetUI4(codecAPI, &codecAPIBPictureCount, 0)
		codecAPISetUI4(codecAPI, &codecAPIGOPSize, uint32(fps*2))
	}
	// Apply low-latency & zero-B-frame settings BEFORE SetOutputType (required by QSV/AMF/MS MFTs).
	applyLowLatencyCodecAPI()

	// Configure Output Media Type (AV1/HEVC/H.264) FIRST (required by Media Foundation encoders).
	var outType uintptr
	if hr, _, _ := procMFCreateMediaType.Call(uintptr(unsafe.Pointer(&outType))); int32(hr) < 0 || outType == 0 {
		comRelease(codecAPI)
		comRelease(eventGen)
		return nil, fmt.Errorf("MFCreateMediaType(out) failed: 0x%08x", uint32(hr))
	}
	defer comRelease(outType)

	sub := mfSubtypeForCodec(codec)
	_ = mfAttrSetGUID(outType, &mfMTMajorType, &mfMediaTypeVideo)
	_ = mfAttrSetGUID(outType, &mfMTSubtype, &sub)
	_ = mfAttrSetUINT32(outType, &mfMTAvgBitrate, uint32(bitrateKbps*1000))
	_ = mfAttrSetUINT32(outType, &mfMTInterlaceMode, 2) // Progressive
	_ = mfAttrSetUINT64(outType, &mfMTFrameSize, packUint64HiLo(uint32(width), uint32(height)))
	_ = mfAttrSetUINT64(outType, &mfMTFrameRate, packUint64HiLo(uint32(fps), 1))
	_ = mfAttrSetUINT64(outType, &mfMTPixelAspectRatio, packUint64HiLo(1, 1))
	framePixels := int64(width) * int64(height)
	pxRate := framePixels * int64(fps)
	switch codec {
	case protocol.StreamCodecH264:
		_ = mfAttrSetUINT32(outType, &mfMTMPEG2Profile, eAVEncH264VProfileMain)
		lvl := uint32(eAVEncH264VLevel41)
		if framePixels > 1920*1088 || pxRate > 1920*1080*62 {
			lvl = eAVEncH264VLevel51
		} else if pxRate > 1920*1080*32 {
			lvl = eAVEncH264VLevel42
		}
		_ = mfAttrSetUINT32(outType, &mfMTMPEG2Level, lvl)
	case protocol.StreamCodecHEVC:
		_ = mfAttrSetUINT32(outType, &mfMTMPEG2Profile, eAVEncH265VProfileMain4208)
		lvl := uint32(eAVEncH265VLevel41)
		if framePixels > 1920*1088 || pxRate > 1920*1080*62 {
			lvl = eAVEncH265VLevel5
		}
		_ = mfAttrSetUINT32(outType, &mfMTMPEG2Level, lvl)
	}

	if hr := comVtblCall(mft, 16, 0, outType, 0); int32(hr) < 0 {
		comRelease(codecAPI)
		comRelease(eventGen)
		return nil, fmt.Errorf("SetOutputType(%s) failed: 0x%08x", codec, uint32(hr))
	}

	// Configure Input Media Type (NV12) with explicit stride, sample size, and square PAR (required by QSV/AMF).
	var inType uintptr
	if hr, _, _ := procMFCreateMediaType.Call(uintptr(unsafe.Pointer(&inType))); int32(hr) < 0 || inType == 0 {
		comRelease(codecAPI)
		comRelease(eventGen)
		return nil, fmt.Errorf("MFCreateMediaType(in) failed: 0x%08x", uint32(hr))
	}
	defer comRelease(inType)

	_ = mfAttrSetGUID(inType, &mfMTMajorType, &mfMediaTypeVideo)
	_ = mfAttrSetGUID(inType, &mfMTSubtype, &mfVideoFormatNV12)
	_ = mfAttrSetUINT32(inType, &mfMTInterlaceMode, 2)
	_ = mfAttrSetUINT64(inType, &mfMTFrameSize, packUint64HiLo(uint32(width), uint32(height)))
	_ = mfAttrSetUINT64(inType, &mfMTFrameRate, packUint64HiLo(uint32(fps), 1))
	_ = mfAttrSetUINT64(inType, &mfMTPixelAspectRatio, packUint64HiLo(1, 1))
	_ = mfAttrSetUINT32(inType, &mfMTDefaultStride, uint32(width))
	_ = mfAttrSetUINT32(inType, &mfMTSampleSize, uint32(width*height*3/2))
	_ = mfAttrSetUINT32(inType, &mfMTFixedSizeSamples, 1)
	_ = mfAttrSetUINT32(inType, &mfMTAllSamplesIndependent, 1)

	if hr := comVtblCall(mft, 15, 0, inType, 0); int32(hr) < 0 {
		comRelease(codecAPI)
		comRelease(eventGen)
		return nil, fmt.Errorf("SetInputType(NV12) failed: 0x%08x", uint32(hr))
	}

	// Re-apply low-latency zero-B-frame CBR settings AFTER SetOutputType/SetInputType so MFTs that
	// reset properties on type negotiation still honor our target bitrate and zero-B-frame limits.
	applyLowLatencyCodecAPI()

	var outStreamInfo mftOutputStreamInfo
	_ = comVtblCall(mft, 7, 0, uintptr(unsafe.Pointer(&outStreamInfo)))
	providesOut := (outStreamInfo.DwFlags & (mftOutputProvidesSamples | mftOutputCanProvideSamples)) != 0
	outBufSize := outStreamInfo.CbSize
	minOutBuf := uint32(width * height)
	if minOutBuf < 1024*1024 {
		minOutBuf = 1024 * 1024
	}
	if outBufSize < minOutBuf {
		outBufSize = minOutBuf
	}

	// Start streaming.
	_ = comVtblCall(mft, 23, mftMessageNotifyBeginStream, 0)
	_ = comVtblCall(mft, 23, mftMessageNotifyStartStream, 0)

	return &winMFH264Encoder{
		codec:       codec,
		mft:         mft,
		codecAPI:    codecAPI,
		eventGen:    eventGen,
		isAsync:     isAsync,
		isHardware:  hw,
		encoderName: name,
		providesOut: providesOut,
		outBufSize:  outBufSize,
		width:       width,
		height:      height,
		fps:         fps,
		bitrateKbps: bitrateKbps,
	}, nil
}

// SetBitrate hot-updates the encoder target bitrate via ICodecAPI without restarting the MFT.
func (e *winMFH264Encoder) SetBitrate(kbps int) {
	if kbps < 400 {
		kbps = 400
	}
	e.mu.Lock()
	if e.closed || e.bitrateKbps == kbps {
		e.mu.Unlock()
		return
	}
	e.bitrateKbps = kbps
	vbvBytes := uint32((kbps * 1000 / 8) / 3)
	if vbvBytes < 48*1024 {
		vbvBytes = 48 * 1024
	}
	codecAPISetUI4(e.codecAPI, &codecAPIMeanBitRate, uint32(kbps*1000))
	codecAPISetUI4(e.codecAPI, &codecAPIMaxBitRate, uint32(kbps*1150))
	codecAPISetUI4(e.codecAPI, &codecAPIBufferSize, vbvBytes)
	e.mu.Unlock()
}

// ForceKeyframe requests an immediate IDR keyframe on the next encoded frame (e.g. on PLI).
func (e *winMFH264Encoder) ForceKeyframe() {
	e.mu.Lock()
	if !e.closed && e.codecAPI != 0 {
		codecAPISetUI4(e.codecAPI, &codecAPIForceKeyFrame, 1)
	}
	e.mu.Unlock()
}

type mfEncodedFrame struct {
	data  []byte
	isKey bool
}

// EncodeNV12 encodes one packed NV12 frame into zero or more independent Annex-B / AV1 access units.
func (e *winMFH264Encoder) EncodeNV12(nv12 []byte, sampleTimeHNS, durationHNS int64) ([]mfEncodedFrame, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || e.mft == 0 {
		return nil, errors.New("encoder closed")
	}

	sample, err := createMFSampleFromBytes(nv12, sampleTimeHNS, durationHNS)
	if err != nil {
		return nil, err
	}
	defer comRelease(sample)

	if e.isAsync {
		return e.encodeAsyncLocked(sample)
	}
	return e.encodeSyncLocked(sample)
}

func (e *winMFH264Encoder) encodeSyncLocked(inSample uintptr) ([]mfEncodedFrame, error) {
	var frames []mfEncodedFrame
	hr := comVtblCall(e.mft, 24, 0, inSample, 0)
	if int32(hr) < 0 {
		// If the sync MFT is not accepting input because output is full, drain first and retry once.
		for i := 0; i < 4; i++ {
			data, isKey, derr := e.drainOutputLocked()
			if derr != nil || len(data) == 0 {
				break
			}
			frames = append(frames, mfEncodedFrame{data: data, isKey: isKey})
		}
		if hr = comVtblCall(e.mft, 24, 0, inSample, 0); int32(hr) < 0 {
			return frames, fmt.Errorf("ProcessInput failed: 0x%08x", uint32(hr))
		}
	}
	for i := 0; i < 4; i++ {
		data, isKey, err := e.drainOutputLocked()
		if err != nil {
			return frames, err
		}
		if len(data) == 0 {
			break
		}
		frames = append(frames, mfEncodedFrame{data: data, isKey: isKey})
	}
	return frames, nil
}

func (e *winMFH264Encoder) encodeAsyncLocked(inSample uintptr) ([]mfEncodedFrame, error) {
	fed := false
	var frames []mfEncodedFrame
	var emptyAfterExtraNeed int

	if e.pendingInputReqs > 0 {
		e.pendingInputReqs--
		if hrIn := comVtblCall(e.mft, 24, 0, inSample, 0); int32(hrIn) < 0 {
			return nil, fmt.Errorf("async ProcessInput failed: 0x%08x", uint32(hrIn))
		}
		fed = true
	}

	deadline := time.Now().Add(200 * time.Millisecond)
	for attempts := 0; attempts < 200 && time.Now().Before(deadline); attempts++ {
		var evt uintptr
		// IMFMediaEventGenerator::GetEvent (slot 3), flags=MF_EVENT_FLAG_NO_WAIT so stalled drivers cannot deadlock Close().
		hr := comVtblCall(e.eventGen, 3, mfEventFlagNoWait, uintptr(unsafe.Pointer(&evt)))
		if uint32(hr) == mfENoEventsAvailable {
			if fed && e.pendingInputReqs > 0 {
				// MFT already asked for the next input; wait only 3ms for an immediately ready output
				// instead of burning the full 200ms deadline on pipelined warmup frames.
				emptyAfterExtraNeed++
				if emptyAfterExtraNeed >= 3 {
					return frames, nil
				}
			}
			time.Sleep(time.Millisecond)
			continue
		}
		if int32(hr) < 0 || evt == 0 {
			return nil, fmt.Errorf("GetEvent failed: 0x%08x", uint32(hr))
		}
		var evType uint32
		comVtblCall(evt, 33, uintptr(unsafe.Pointer(&evType)))
		comRelease(evt)

		switch evType {
		case meTransformNeedInput:
			if !fed {
				if hrIn := comVtblCall(e.mft, 24, 0, inSample, 0); int32(hrIn) < 0 {
					return nil, fmt.Errorf("async ProcessInput failed: 0x%08x", uint32(hrIn))
				}
				fed = true
				if len(frames) > 0 {
					return frames, nil
				}
			} else {
				e.pendingInputReqs++
				if len(frames) > 0 || e.pendingInputReqs >= 2 {
					return frames, nil
				}
			}
		case meTransformHaveOutput:
			data, idr, err := e.drainOutputLocked()
			if err != nil {
				return nil, err
			}
			if len(data) > 0 {
				// Never concatenate separate access units; emit each drained sample as its own WebCodecs chunk.
				frames = append(frames, mfEncodedFrame{data: data, isKey: idr})
				if fed {
					return frames, nil
				}
			}
		}
	}
	return frames, nil
}

func (e *winMFH264Encoder) drainOutputLocked() ([]byte, bool, error) {
	for retry := 0; retry < 3; retry++ {
		var outBuf mftOutputDataBuffer
		var allocatedSample uintptr
		if !e.providesOut {
			var err error
			allocatedSample, err = createEmptyMFSample(e.outBufSize)
			if err != nil {
				return nil, false, err
			}
			outBuf.PSample = allocatedSample
		}
		var status uint32
		hr := comVtblCall(e.mft, 25, 0, 1, uintptr(unsafe.Pointer(&outBuf)), uintptr(unsafe.Pointer(&status)))
		if outBuf.PEvents != 0 {
			comRelease(outBuf.PEvents)
		}
		if uint32(hr) == mfETransformNeedMoreInput {
			comRelease(allocatedSample)
			return nil, false, nil
		}
		if uint32(hr) == mfETransformStreamChange {
			comRelease(allocatedSample)
			// Per MF contract: renegotiate output media type (GetOutputAvailableType -> SetOutputType),
			// refresh GetOutputStreamInfo, and immediately retry ProcessOutput.
			var newOutType uintptr
			if int32(comVtblCall(e.mft, 14, 0, 0, uintptr(unsafe.Pointer(&newOutType)))) >= 0 && newOutType != 0 {
				_ = comVtblCall(e.mft, 16, 0, newOutType, 0)
				comRelease(newOutType)
			}
			var outStreamInfo mftOutputStreamInfo
			if int32(comVtblCall(e.mft, 7, 0, uintptr(unsafe.Pointer(&outStreamInfo)))) >= 0 {
				e.providesOut = (outStreamInfo.DwFlags & (mftOutputProvidesSamples | mftOutputCanProvideSamples)) != 0
				if outStreamInfo.CbSize > e.outBufSize {
					e.outBufSize = outStreamInfo.CbSize
				}
			}
			continue
		}
		if int32(hr) < 0 {
			comRelease(allocatedSample)
			return nil, false, fmt.Errorf("ProcessOutput failed: 0x%08x", uint32(hr))
		}

		sample := outBuf.PSample
		if sample == 0 {
			comRelease(allocatedSample)
			return nil, false, nil
		}
		defer comRelease(sample)

		cleanVal, cleanOK := mfAttrGetUINT32(sample, &mfSampleExtensionCleanPoint)
		cleanPoint := cleanOK && cleanVal != 0

		raw, err := readBytesFromMFSample(sample)
		if err != nil || len(raw) == 0 {
			return nil, false, err
		}
		switch e.codec {
		case protocol.StreamCodecHEVC:
			norm, isKey := e.hevcCache.ProcessAccessUnitWithHint(raw, cleanPoint)
			return norm, isKey, nil
		case protocol.StreamCodecAV1:
			norm, isKey := e.av1Cache.ProcessAccessUnit(raw, cleanPoint)
			return norm, isKey, nil
		default:
			norm, isIDR := e.paramCache.ProcessAccessUnitWithHint(raw, cleanPoint)
			return norm, isIDR, nil
		}
	}
	return nil, false, nil
}

func createMFSampleFromBytes(data []byte, sampleTimeHNS, durationHNS int64) (uintptr, error) {
	var sample uintptr
	if hr, _, _ := procMFCreateSample.Call(uintptr(unsafe.Pointer(&sample))); int32(hr) < 0 || sample == 0 {
		return 0, fmt.Errorf("MFCreateSample failed: 0x%08x", uint32(hr))
	}
	var buf uintptr
	if hr, _, _ := procMFCreateMemoryBuffer.Call(uintptr(len(data)), uintptr(unsafe.Pointer(&buf))); int32(hr) < 0 || buf == 0 {
		comRelease(sample)
		return 0, fmt.Errorf("MFCreateMemoryBuffer failed: 0x%08x", uint32(hr))
	}
	var ptr uintptr
	if hr := comVtblCall(buf, 3, uintptr(unsafe.Pointer(&ptr)), 0, 0); int32(hr) < 0 || ptr == 0 {
		comRelease(buf)
		comRelease(sample)
		return 0, fmt.Errorf("IMFMediaBuffer::Lock failed: 0x%08x", uint32(hr))
	}
	dst := unsafe.Slice((*byte)(cPtr(ptr)), len(data))
	copy(dst, data)
	comVtblCall(buf, 4)                     // Unlock
	comVtblCall(buf, 6, uintptr(len(data))) // SetCurrentLength
	comVtblCall(sample, 42, buf)            // AddBuffer
	comRelease(buf)
	comVtblCall(sample, 36, uintptr(sampleTimeHNS)) // SetSampleTime
	comVtblCall(sample, 38, uintptr(durationHNS))   // SetSampleDuration
	return sample, nil
}

func createEmptyMFSample(capacity uint32) (uintptr, error) {
	var sample uintptr
	if hr, _, _ := procMFCreateSample.Call(uintptr(unsafe.Pointer(&sample))); int32(hr) < 0 || sample == 0 {
		return 0, fmt.Errorf("MFCreateSample failed: 0x%08x", uint32(hr))
	}
	var buf uintptr
	if hr, _, _ := procMFCreateMemoryBuffer.Call(uintptr(capacity), uintptr(unsafe.Pointer(&buf))); int32(hr) < 0 || buf == 0 {
		comRelease(sample)
		return 0, fmt.Errorf("MFCreateMemoryBuffer failed: 0x%08x", uint32(hr))
	}
	comVtblCall(sample, 42, buf)
	comRelease(buf)
	return sample, nil
}

func readBytesFromMFSample(sample uintptr) ([]byte, error) {
	var buf uintptr
	// IMFSample::ConvertToContiguousBuffer = slot 41
	if hr := comVtblCall(sample, 41, uintptr(unsafe.Pointer(&buf))); int32(hr) < 0 || buf == 0 {
		return nil, fmt.Errorf("ConvertToContiguousBuffer failed: 0x%08x", uint32(hr))
	}
	defer comRelease(buf)

	var ptr uintptr
	var maxLen, curLen uint32
	if hr := comVtblCall(buf, 3, uintptr(unsafe.Pointer(&ptr)), uintptr(unsafe.Pointer(&maxLen)), uintptr(unsafe.Pointer(&curLen))); int32(hr) < 0 || ptr == 0 {
		return nil, fmt.Errorf("IMFMediaBuffer::Lock(out) failed: 0x%08x", uint32(hr))
	}
	defer comVtblCall(buf, 4)
	if curLen == 0 {
		return nil, nil
	}
	out := make([]byte, curLen)
	copy(out, unsafe.Slice((*byte)(cPtr(ptr)), curLen))
	return out, nil
}

func (e *winMFH264Encoder) Close() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	if e.mft != 0 {
		comVtblCall(e.mft, 23, mftMessageNotifyEndOfStream, 0)
		comVtblCall(e.mft, 23, mftMessageCommandDrain, 0)
		mfShutdownTransform(e.mft)
	}
	comRelease(e.codecAPI)
	comRelease(e.eventGen)
	comRelease(e.mft)
	e.codecAPI = 0
	e.eventGen = 0
	e.mft = 0
	e.mu.Unlock()
	mfReleaseStartup()
}
