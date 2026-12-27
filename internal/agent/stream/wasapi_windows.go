//go:build windows

package stream

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	modMMDevAPI = windows.NewLazySystemDLL("mmdevapi.dll")

	procActivateAudioInterfaceAsync = modMMDevAPI.NewProc("ActivateAudioInterfaceAsync")
	procLocalAlloc                  = modKernel32.NewProc("LocalAlloc")
	procLocalFree                   = modKernel32.NewProc("LocalFree")
)

const (
	clsctxAll                      = 0x17
	eRender                        = 0
	eConsole                       = 0
	audclntSharemodeShared         = 0
	audclntStreamflagsLoopback     = 0x00020000
	audclntStreamflagsAutoConvert  = 0x80000000
	audclntStreamflagsSrcDefault   = 0x08000000
	audclntBufferflagsSilent       = 0x2
	audclntSBufferEmpty            = 0x08890001
	waveFormatPCM                  = 1
	waveFormatIEEEFloat            = 3
	waveFormatExtensible           = 0xFFFE
	vtBlob                         = 65
	audioActivationProcessLoopback = 1
	processLoopbackIncludeTree     = 0
	lmemZeroInit                   = 0x0040
	eNoInterface                   = 0x80004002
)

var (
	clsidMMDeviceEnumerator = windows.GUID{Data1: 0xbcde0395, Data2: 0xe52f, Data3: 0x467c, Data4: [8]byte{0x8e, 0x3d, 0xc4, 0x57, 0x92, 0x91, 0x69, 0x2e}}
	iidIMMDeviceEnumerator  = windows.GUID{Data1: 0xa95664d2, Data2: 0x9614, Data3: 0x4f35, Data4: [8]byte{0xa7, 0x46, 0xde, 0x8d, 0xb6, 0x36, 0x17, 0xe6}}
	iidIAudioClient         = windows.GUID{Data1: 0x1cb9ad4c, Data2: 0xdbfa, Data3: 0x4c32, Data4: [8]byte{0xb1, 0x78, 0xc2, 0xf5, 0x68, 0xa7, 0x03, 0xb2}}
	iidIAudioCaptureClient  = windows.GUID{Data1: 0xc8adbd64, Data2: 0xe71e, Data3: 0x48a0, Data4: [8]byte{0xa4, 0xde, 0x18, 0x5c, 0x39, 0x5c, 0xd3, 0x17}}
	iidIUnknown             = windows.GUID{Data1: 0x00000000, Data2: 0x0000, Data3: 0x0000, Data4: [8]byte{0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x46}}
	iidIAgileObject         = windows.GUID{Data1: 0x94ea2b94, Data2: 0xe9cc, Data3: 0x49e0, Data4: [8]byte{0xc0, 0xff, 0xee, 0x64, 0xca, 0x8f, 0x5b, 0x90}}
	iidActivateHandler      = windows.GUID{Data1: 0x41d949ab, Data2: 0x9862, Data3: 0x444a, Data4: [8]byte{0x80, 0xf6, 0xc2, 0x61, 0x33, 0x4d, 0xa5, 0xeb}}
	ksSubtypeIEEEFloat      = windows.GUID{Data1: 0x00000003, Data2: 0x0000, Data3: 0x0010, Data4: [8]byte{0x80, 0x00, 0x00, 0xaa, 0x00, 0x38, 0x9b, 0x71}}
)

type waveFormatEx struct {
	WFormatTag      uint16
	NChannels       uint16
	NSamplesPerSec  uint32
	NAvgBytesPerSec uint32
	NBlockAlign     uint16
	WBitsPerSample  uint16
	CbSize          uint16
}

const (
	// In Windows C ABI (#pragma pack(1)), WAVEFORMATEX is 18 bytes, followed by
	// wValidBitsPerSample (2B at 18..19), dwChannelMask (4B at 20..23), and SubFormat GUID (16B at 24..39).
	waveFormatExtensibleSubFormatOffset = 24
)

type audioClientActivationParams struct {
	ActivationType      uint32
	TargetProcessId     uint32
	ProcessLoopbackMode uint32
}

type propVariantBlob struct {
	Vt        uint16
	Reserved1 uint16
	Reserved2 uint16
	Reserved3 uint16
	CbSize    uint32
	_         uint32
	PBlobData uintptr
}

// Unmanaged COM object implementing IActivateAudioInterfaceCompletionHandler + IAgileObject.
// Allocated via LocalAlloc so Go GC never moves it while Windows holds a COM reference.
type audioActivateHandler struct {
	vtbl   uintptr
	refCnt int32
	_      int32
	event  windows.Handle
	hr     int32
	_      int32
	client uintptr
}

var (
	audioHandlerVtblOnce sync.Once
	audioHandlerVtbl     [4]uintptr
)

func initAudioHandlerVtbl() {
	audioHandlerVtblOnce.Do(func() {
		audioHandlerVtbl[0] = syscall.NewCallback(audioHandlerQI)
		audioHandlerVtbl[1] = syscall.NewCallback(audioHandlerAddRef)
		audioHandlerVtbl[2] = syscall.NewCallback(audioHandlerRelease)
		audioHandlerVtbl[3] = syscall.NewCallback(audioHandlerCompleted)
	})
}

func audioHandlerQI(this, riid, ppv uintptr) uintptr {
	if riid == 0 || ppv == 0 {
		return eNoInterface
	}
	g := *(*windows.GUID)(cPtr(riid))
	if g == iidIUnknown || g == iidIAgileObject || g == iidActivateHandler {
		*(*uintptr)(cPtr(ppv)) = this
		audioHandlerAddRef(this)
		return 0
	}
	*(*uintptr)(cPtr(ppv)) = 0
	return eNoInterface
}

func audioHandlerAddRef(this uintptr) uintptr {
	h := (*audioActivateHandler)(cPtr(this))
	return uintptr(atomic.AddInt32(&h.refCnt, 1))
}

func audioHandlerRelease(this uintptr) uintptr {
	h := (*audioActivateHandler)(cPtr(this))
	n := atomic.AddInt32(&h.refCnt, -1)
	if n == 0 {
		if unclaimed := atomic.SwapUintptr(&h.client, 0); unclaimed != 0 {
			comRelease(unclaimed)
		}
		if h.event != 0 {
			_ = windows.CloseHandle(h.event)
			h.event = 0
		}
		_, _, _ = procLocalFree.Call(this)
	}
	return uintptr(n)
}

func audioHandlerCompleted(this, asyncOp uintptr) uintptr {
	h := (*audioActivateHandler)(cPtr(this))
	if asyncOp != 0 {
		var actHR int32
		var unk uintptr
		// IActivateAudioInterfaceAsyncOperation::GetActivateResult = slot 3
		hr := comVtblCall(asyncOp, 3, uintptr(unsafe.Pointer(&actHR)), uintptr(unsafe.Pointer(&unk)))
		if int32(hr) < 0 {
			atomic.StoreInt32(&h.hr, int32(hr))
		} else {
			atomic.StoreInt32(&h.hr, actHR)
			if prev := atomic.SwapUintptr(&h.client, unk); prev != 0 {
				comRelease(prev)
			}
		}
	} else {
		atomic.StoreInt32(&h.hr, -1)
	}
	if h.event != 0 {
		_ = windows.SetEvent(h.event)
	}
	return 0
}

// activateProcessLoopbackAudioClient opens a Windows 10 2004+ / Windows 11 WASAPI Process Loopback
// IAudioClient targeting only targetPID (and its child processes), eliminating teammate voice echo.
func activateProcessLoopbackAudioClient(targetPID uint32) (uintptr, error) {
	if targetPID == 0 {
		return 0, errors.New("target PID is zero")
	}
	if err := procActivateAudioInterfaceAsync.Find(); err != nil {
		return 0, fmt.Errorf("ActivateAudioInterfaceAsync unavailable: %w", err)
	}
	initAudioHandlerVtbl()

	evt, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		return 0, err
	}
	mem, _, _ := procLocalAlloc.Call(lmemZeroInit, unsafe.Sizeof(audioActivateHandler{}))
	if mem == 0 {
		_ = windows.CloseHandle(evt)
		return 0, errors.New("LocalAlloc(audioActivateHandler) failed")
	}
	h := (*audioActivateHandler)(cPtr(mem))
	h.vtbl = uintptr(unsafe.Pointer(&audioHandlerVtbl[0]))
	h.refCnt = 1 // caller's ref; released via audioHandlerRelease
	h.event = evt
	defer audioHandlerRelease(mem)

	params := audioClientActivationParams{
		ActivationType:      audioActivationProcessLoopback,
		TargetProcessId:     targetPID,
		ProcessLoopbackMode: processLoopbackIncludeTree,
	}
	pv := propVariantBlob{
		Vt:        vtBlob,
		CbSize:    uint32(unsafe.Sizeof(params)),
		PBlobData: uintptr(unsafe.Pointer(&params)),
	}
	devID, err := windows.UTF16PtrFromString(`VAD\Process_Loopback`)
	if err != nil {
		return 0, err
	}

	var asyncOp uintptr
	hr, _, _ := procActivateAudioInterfaceAsync.Call(
		uintptr(unsafe.Pointer(devID)),
		uintptr(unsafe.Pointer(&iidIAudioClient)),
		uintptr(unsafe.Pointer(&pv)),
		mem,
		uintptr(unsafe.Pointer(&asyncOp)),
	)
	runtime.KeepAlive(params)
	runtime.KeepAlive(pv)
	runtime.KeepAlive(devID)

	if int32(hr) < 0 {
		return 0, fmt.Errorf("ActivateAudioInterfaceAsync failed: 0x%08x", uint32(hr))
	}
	defer comRelease(asyncOp)

	waitRes, err := windows.WaitForSingleObject(evt, 3000)
	if err != nil || waitRes != windows.WAIT_OBJECT_0 {
		return 0, fmt.Errorf("WASAPI process loopback activation timed out (res=%d)", waitRes)
	}
	actHR := atomic.LoadInt32(&h.hr)
	unk := atomic.SwapUintptr(&h.client, 0)
	if actHR < 0 || unk == 0 {
		comRelease(unk)
		return 0, fmt.Errorf("WASAPI process loopback activate result failed: 0x%08x", uint32(actHR))
	}

	audioClient, err := comQueryInterface(unk, &iidIAudioClient)
	comRelease(unk)
	if err != nil {
		return 0, err
	}
	return audioClient, nil
}

// activateDefaultRenderLoopbackAudioClient opens the default Windows render endpoint in loopback mode.
func activateDefaultRenderLoopbackAudioClient() (uintptr, error) {
	var enumerator uintptr
	hr, _, _ := procCoCreateInstance.Call(
		uintptr(unsafe.Pointer(&clsidMMDeviceEnumerator)),
		0,
		clsctxAll,
		uintptr(unsafe.Pointer(&iidIMMDeviceEnumerator)),
		uintptr(unsafe.Pointer(&enumerator)),
	)
	if int32(hr) < 0 || enumerator == 0 {
		return 0, fmt.Errorf("CoCreateInstance(IMMDeviceEnumerator) failed: 0x%08x", uint32(hr))
	}
	defer comRelease(enumerator)

	var dev uintptr
	// IMMDeviceEnumerator::GetDefaultAudioEndpoint = slot 4
	hr2 := comVtblCall(enumerator, 4, eRender, eConsole, uintptr(unsafe.Pointer(&dev)))
	if int32(hr2) < 0 || dev == 0 {
		return 0, fmt.Errorf("GetDefaultAudioEndpoint failed: 0x%08x", uint32(hr2))
	}
	defer comRelease(dev)

	var client uintptr
	// IMMDevice::Activate = slot 3
	hr3 := comVtblCall(dev, 3, uintptr(unsafe.Pointer(&iidIAudioClient)), clsctxAll, 0, uintptr(unsafe.Pointer(&client)))
	if int32(hr3) < 0 || client == 0 {
		return 0, fmt.Errorf("IMMDevice::Activate(IAudioClient) failed: 0x%08x", uint32(hr3))
	}
	return client, nil
}

// winWASAPISource captures stereo game audio on Windows via WASAPI Process Loopback (when targetPID > 0)
// or system render loopback fallback, resampling to 48 kHz stereo IMA-ADPCM 20 ms frames.
type winWASAPISource struct {
	targetPID uint32
	mu        sync.Mutex
	cancel    context.CancelFunc
	done      chan struct{}
	closed    bool
}

func newWinWASAPISource(targetPID uint32) *winWASAPISource {
	return &winWASAPISource{targetPID: targetPID}
}

func (s *winWASAPISource) Start(ctx context.Context, onFrame func(AudioFrame)) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("audio source closed")
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.done = make(chan struct{})
	s.mu.Unlock()

	go s.loop(runCtx, onFrame)
	return nil
}

func (s *winWASAPISource) Close() {
	s.mu.Lock()
	s.closed = true
	cancel := s.cancel
	done := s.done
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(1500 * time.Millisecond):
		}
	}
}

func (s *winWASAPISource) loop(ctx context.Context, onFrame func(AudioFrame)) {
	defer close(s.done)

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	hrCo, _, _ := procCoInitializeEx.Call(0, coinitMultithreaded)
	if hrCo == 0 || hrCo == 1 {
		defer procCoUninitialize.Call()
	}

	codec := NewStereoADPCMCodec()
	startTime := time.Now()

	// Reconnect loop: transparently recovers when USB/Bluetooth headphones are plugged/unplugged,
	// default playback device changes, or Windows Audio service restarts (AUDCLNT_E_DEVICE_INVALIDATED).
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if !s.runCaptureSession(ctx, codec, startTime, onFrame) {
			return
		}
		timer := time.NewTimer(300 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// runCaptureSession opens one WASAPI loopback session and captures until ctx is canceled (returns false)
// or the audio device is invalidated / fails (returns true so the caller can re-bind cleanly).
func (s *winWASAPISource) runCaptureSession(ctx context.Context, codec *StereoADPCMCodec, startTime time.Time, onFrame func(AudioFrame)) bool {
	var (
		client       uintptr
		processMode  bool
		srcRate      = StreamAudioSampleRate
		srcChannels  = StreamAudioChannels
		isFloat32    = true
		bytesPerSamp = 4
	)

	if s.targetPID > 0 {
		if c, err := activateProcessLoopbackAudioClient(s.targetPID); err == nil {
			client = c
			processMode = true
		}
	}
	if client == 0 {
		c, err := activateDefaultRenderLoopbackAudioClient()
		if err != nil {
			return true
		}
		client = c
	}
	defer func() {
		if client != 0 {
			comRelease(client)
		}
	}()

	init48kFloat := func(c uintptr) bool {
		wfx := waveFormatEx{
			WFormatTag:      waveFormatIEEEFloat,
			NChannels:       StreamAudioChannels,
			NSamplesPerSec:  StreamAudioSampleRate,
			WBitsPerSample:  32,
			NBlockAlign:     StreamAudioChannels * 4,
			NAvgBytesPerSec: StreamAudioSampleRate * StreamAudioChannels * 4,
			CbSize:          0,
		}
		flags := uintptr(audclntStreamflagsLoopback | audclntStreamflagsAutoConvert | audclntStreamflagsSrcDefault)
		hr := comVtblCall(c, 3, audclntSharemodeShared, flags, 400000, 0, uintptr(unsafe.Pointer(&wfx)), 0)
		runtime.KeepAlive(wfx)
		return int32(hr) >= 0
	}

	initialized := false
	if processMode {
		if init48kFloat(client) {
			initialized = true
		} else {
			// Fallback to default render loopback if Process Loopback fails on older Win10 builds.
			comRelease(client)
			client = 0
			c, err := activateDefaultRenderLoopbackAudioClient()
			if err != nil {
				return true
			}
			client = c
			processMode = false
		}
	}

	if !processMode && !initialized {
		// Prefer OS-managed 48 kHz stereo float32 conversion (AUDCLNT_STREAMFLAGS_AUTOCONVERTPCM) so
		// 44.1/96 kHz endpoints, 24/32-bit int PCM, and 5.1/7.1 headsets are resampled & downmixed cleanly.
		if init48kFloat(client) {
			initialized = true
		} else {
			var mixPtr uintptr
			// IAudioClient::GetMixFormat = slot 8
			if hr := comVtblCall(client, 8, uintptr(unsafe.Pointer(&mixPtr))); int32(hr) < 0 || mixPtr == 0 {
				return true
			}
			wfx := (*waveFormatEx)(cPtr(mixPtr))
			srcRate = int(wfx.NSamplesPerSec)
			srcChannels = int(wfx.NChannels)
			bytesPerSamp = int(wfx.WBitsPerSample) / 8
			if wfx.WFormatTag == waveFormatIEEEFloat {
				isFloat32 = true
			} else if wfx.WFormatTag == waveFormatExtensible && wfx.CbSize >= 22 {
				subFmt := *(*windows.GUID)(unsafe.Add(cPtr(mixPtr), waveFormatExtensibleSubFormatOffset))
				isFloat32 = (subFmt == ksSubtypeIEEEFloat)
			} else {
				isFloat32 = false
			}
			if srcRate <= 0 || srcChannels <= 0 || srcChannels > 8 {
				_, _, _ = procCoTaskMemFree.Call(mixPtr)
				return true
			}

			// IAudioClient::Initialize = slot 3
			hr := comVtblCall(client, 3, audclntSharemodeShared, audclntStreamflagsLoopback, 400000, 0, mixPtr, 0)
			_, _, _ = procCoTaskMemFree.Call(mixPtr)
			if int32(hr) < 0 {
				return true
			}
		}
	}

	var capClient uintptr
	// IAudioClient::GetService = slot 14
	if hr := comVtblCall(client, 14, uintptr(unsafe.Pointer(&iidIAudioCaptureClient)), uintptr(unsafe.Pointer(&capClient))); int32(hr) < 0 || capClient == 0 {
		return true
	}
	defer comRelease(capClient)

	// IAudioClient::Start = slot 10
	if hr := comVtblCall(client, 10); int32(hr) < 0 {
		return true
	}
	defer comVtblCall(client, 11) // Stop

	frameSamples := StreamAudioFrameSamplesPerCh * StreamAudioChannels // 1920 int16 per 20 ms
	pcmBuf := make([]int16, 0, frameSamples*4)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}

		for {
			var packetFrames uint32
			// IAudioCaptureClient::GetNextPacketSize = slot 5
			hrSize := comVtblCall(capClient, 5, uintptr(unsafe.Pointer(&packetFrames)))
			if int32(hrSize) < 0 {
				// Device invalidated / disconnected — tear down and re-bind cleanly.
				return true
			}
			if packetFrames == 0 {
				break
			}

			var dataPtr uintptr
			var numFrames uint32
			var flags uint32
			// IAudioCaptureClient::GetBuffer = slot 3
			hrBuf := comVtblCall(capClient, 3, uintptr(unsafe.Pointer(&dataPtr)), uintptr(unsafe.Pointer(&numFrames)), uintptr(unsafe.Pointer(&flags)), 0, 0)
			if uint32(hrBuf) == audclntSBufferEmpty {
				break
			}
			if int32(hrBuf) < 0 {
				return true
			}
			if numFrames > 0 {
				if (flags&audclntBufferflagsSilent) != 0 || dataPtr == 0 {
					outFrames := int(int64(numFrames) * StreamAudioSampleRate / int64(maxInt(srcRate, 1)))
					for i := 0; i < outFrames*2; i++ {
						pcmBuf = append(pcmBuf, 0)
					}
				} else if isFloat32 && bytesPerSamp == 4 {
					floats := unsafe.Slice((*float32)(cPtr(dataPtr)), int(numFrames)*srcChannels)
					pcmBuf = append(pcmBuf, ResampleFloat32ToStereo48kPCM16(floats, srcRate, srcChannels)...)
				} else if !isFloat32 && bytesPerSamp == 2 {
					raw16 := unsafe.Slice((*int16)(cPtr(dataPtr)), int(numFrames)*srcChannels)
					floats := make([]float32, len(raw16))
					for i, v := range raw16 {
						floats[i] = float32(v) / 32768.0
					}
					pcmBuf = append(pcmBuf, ResampleFloat32ToStereo48kPCM16(floats, srcRate, srcChannels)...)
				} else if !isFloat32 && bytesPerSamp == 4 {
					raw32 := unsafe.Slice((*int32)(cPtr(dataPtr)), int(numFrames)*srcChannels)
					floats := make([]float32, len(raw32))
					for i, v := range raw32 {
						floats[i] = float32(v) / 2147483648.0
					}
					pcmBuf = append(pcmBuf, ResampleFloat32ToStereo48kPCM16(floats, srcRate, srcChannels)...)
				}
			}
			// IAudioCaptureClient::ReleaseBuffer = slot 4
			comVtblCall(capClient, 4, uintptr(numFrames))

			for len(pcmBuf) >= frameSamples {
				chunk := pcmBuf[:frameSamples]
				encoded := codec.Encode(chunk)
				if len(encoded) > 0 && onFrame != nil {
					onFrame(AudioFrame{
						TimestampUs: uint32(time.Since(startTime).Microseconds()),
						SampleRate:  StreamAudioSampleRate,
						Channels:    StreamAudioChannels,
						Payload:     encoded,
					})
				}
				rem := copy(pcmBuf, pcmBuf[frameSamples:])
				pcmBuf = pcmBuf[:rem]
			}
		}
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
