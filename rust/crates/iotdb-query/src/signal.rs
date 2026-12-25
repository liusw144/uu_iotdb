// Ported from:
// - library-udf/src/main/java/org/apache/iotdb/library/frequency/UDTFFFT.java
// - library-udf/src/main/java/org/apache/iotdb/library/frequency/util/FFTUtil.java
// - library-udf/src/main/java/org/apache/iotdb/library/frequency/UDTFHighPass.java
// - library-udf/src/main/java/org/apache/iotdb/library/frequency/UDTFLowPass.java
// - library-udf/src/main/java/org/apache/iotdb/library/dmatch/UDTFXCorr.java
// - library-udf/src/main/java/org/apache/iotdb/library/dmatch/util/CrossCorrelation.java
//! Pure-Rust zero-C-dependency IoTDB 2.0.12 signal processing functions (`FFT`, `HighPass`,
//! `LowPass`, `XCorr`) backed by arbitrary-length Radix-2 + Bluestein Chirp-Z FFT.

use std::f64::consts::PI;
use std::ops::{Add, Mul, Sub};

use iotdb_common::{IoTDBError, Result, TSStatusCode};

/// Minimal zero-dependency complex number in `f64`.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Complex64 {
    pub re: f64,
    pub im: f64,
}

impl Complex64 {
    #[inline]
    pub const fn new(re: f64, im: f64) -> Self {
        Self { re, im }
    }

    #[inline]
    pub fn conj(self) -> Self {
        Self::new(self.re, -self.im)
    }

    #[inline]
    pub fn norm_sqr(self) -> f64 {
        self.re * self.re + self.im * self.im
    }

    #[inline]
    pub fn abs(self) -> f64 {
        self.norm_sqr().sqrt()
    }

    #[inline]
    pub fn arg(self) -> f64 {
        self.im.atan2(self.re)
    }

    #[inline]
    pub fn from_polar_unit(angle: f64) -> Self {
        let (sin, cos) = angle.sin_cos();
        Self::new(cos, sin)
    }
}

impl Add for Complex64 {
    type Output = Self;
    #[inline]
    fn add(self, rhs: Self) -> Self {
        Self::new(self.re + rhs.re, self.im + rhs.im)
    }
}

impl Sub for Complex64 {
    type Output = Self;
    #[inline]
    fn sub(self, rhs: Self) -> Self {
        Self::new(self.re - rhs.re, self.im - rhs.im)
    }
}

impl Mul for Complex64 {
    type Output = Self;
    #[inline]
    fn mul(self, rhs: Self) -> Self {
        Self::new(
            self.re * rhs.re - self.im * rhs.im,
            self.re * rhs.im + self.im * rhs.re,
        )
    }
}

/// Output component selector for [`fft`] (`UDTFFFT.java`: `'abs'`, `'real'`, `'imag'`, `'angle'`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FftResultMode {
    #[default]
    Abs,
    Real,
    Imag,
    Angle,
}

impl FftResultMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "abs" => Ok(Self::Abs),
            "real" => Ok(Self::Real),
            "imag" => Ok(Self::Imag),
            "angle" => Ok(Self::Angle),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("FFT result mode must be 'real', 'imag', 'abs', or 'angle', got '{other}'"),
            )),
        }
    }
}

/// In-place iterative Cooley-Tukey Radix-2 FFT (`data.len()` must be a power of 2).
fn radix2_fft_in_place(data: &mut [Complex64], inverse: bool) {
    let n = data.len();
    debug_assert!(n.is_power_of_two());
    if n <= 1 {
        return;
    }

    // Bit-reversal permutation.
    let mut j = 0usize;
    for i in 1..n {
        let mut bit = n >> 1;
        while j & bit != 0 {
            j ^= bit;
            bit >>= 1;
        }
        j ^= bit;
        if i < j {
            data.swap(i, j);
        }
    }

    let sign = if inverse { 1.0 } else { -1.0 };
    let mut len = 2usize;
    while len <= n {
        let half = len >> 1;
        let angle_step = sign * 2.0 * PI / (len as f64);
        let w_step = Complex64::from_polar_unit(angle_step);
        for chunk_start in (0..n).step_by(len) {
            let mut w = Complex64::new(1.0, 0.0);
            for k in 0..half {
                let u = data[chunk_start + k];
                let v = data[chunk_start + k + half].mul(w);
                data[chunk_start + k] = u.add(v);
                data[chunk_start + k + half] = u.sub(v);
                w = w.mul(w_step);
            }
        }
        len <<= 1;
    }

    if inverse {
        let inv_n = 1.0 / (n as f64);
        for c in data.iter_mut() {
            c.re *= inv_n;
            c.im *= inv_n;
        }
    }
}

/// Arbitrary-length $O(N \log N)$ complex forward DFT (`X[k] = sum_{n=0}^{N-1} x[n] * e^{-i 2 pi k n / N}`),
/// dispatching to Radix-2 when `n` is a power of 2 and Bluestein's Chirp-Z transform otherwise.
pub fn fft_forward(input: &[Complex64]) -> Vec<Complex64> {
    let n = input.len();
    if n <= 1 {
        return input.to_vec();
    }
    if n.is_power_of_two() {
        let mut buf = input.to_vec();
        radix2_fft_in_place(&mut buf, false);
        return buf;
    }

    // Bluestein's algorithm for arbitrary N:
    // X[k] = w_k * sum_n (x[n] * w_n) * w_{k-n}^*, where w_m = exp(-i * pi * m^2 / N).
    let m = (2 * n - 1).next_power_of_two();
    let mut chirp = Vec::with_capacity(n);
    for k in 0..n {
        // Reduce k^2 mod (2*N) to keep trigonometric arguments small and accurate for large N.
        let k2 = ((k as u128 * k as u128) % (2 * n as u128)) as f64;
        let angle = -PI * k2 / (n as f64);
        chirp.push(Complex64::from_polar_unit(angle));
    }

    let mut a = vec![Complex64::default(); m];
    for i in 0..n {
        a[i] = input[i].mul(chirp[i]);
    }

    let mut b = vec![Complex64::default(); m];
    b[0] = chirp[0].conj();
    for i in 1..n {
        let c = chirp[i].conj();
        b[i] = c;
        b[m - i] = c;
    }

    radix2_fft_in_place(&mut a, false);
    radix2_fft_in_place(&mut b, false);
    for i in 0..m {
        a[i] = a[i].mul(b[i]);
    }
    radix2_fft_in_place(&mut a, true);

    let mut out = Vec::with_capacity(n);
    for k in 0..n {
        out.push(a[k].mul(chirp[k]));
    }
    out
}

/// Arbitrary-length normalized $O(N \log N)$ inverse complex DFT
/// (`x[n] = (1/N) * sum_{k=0}^{N-1} X[k] * e^{+i 2 pi k n / N}`).
pub fn fft_inverse(input: &[Complex64]) -> Vec<Complex64> {
    let n = input.len();
    if n <= 1 {
        return input.to_vec();
    }
    if n.is_power_of_two() {
        let mut buf = input.to_vec();
        radix2_fft_in_place(&mut buf, true);
        return buf;
    }
    // Use conjugate identity: IFFT(X) = conj(FFT(conj(X))) / N.
    let conj_in: Vec<Complex64> = input.iter().map(|c| c.conj()).collect();
    let mut res = fft_forward(&conj_in);
    let inv_n = 1.0 / (n as f64);
    for c in &mut res {
        c.re *= inv_n;
        c.im = -c.im * inv_n;
    }
    res
}

fn extract_fft_component(c: Complex64, mode: FftResultMode) -> f64 {
    match mode {
        FftResultMode::Real => c.re,
        FftResultMode::Imag => c.im,
        FftResultMode::Abs => c.abs(),
        FftResultMode::Angle => c.arg(),
    }
}

/// Computes IoTDB `FFT` over finite values (`UDTFFFT.java` + `FFTUtil.java`), returning
/// `(bin_index, value)` pairs.
pub fn fft(values: &[f64], mode: FftResultMode, compress: Option<f64>) -> Result<Vec<(i64, f64)>> {
    if let Some(rate) = compress {
        if !(rate > 0.0 && rate <= 1.0) {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("FFT compress rate must be in (0, 1], got {rate}"),
            ));
        }
    }
    let finite: Vec<Complex64> = values
        .iter()
        .copied()
        .filter(|v| v.is_finite())
        .map(|v| Complex64::new(v, 0.0))
        .collect();
    let n = finite.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    let spectrum = fft_forward(&finite);

    if let Some(rate) = compress {
        let total_energy: f64 = spectrum.iter().map(|c| c.norm_sqr()).sum();
        let mut out = Vec::new();
        let mut acc = spectrum[0].norm_sqr();
        out.push((0, extract_fft_component(spectrum[0], mode)));
        for (i, c) in spectrum.iter().enumerate().take(n / 2 + 1).skip(1) {
            out.push((i as i64, extract_fft_component(*c, mode)));
            acc += c.norm_sqr() * 2.0;
            if acc > rate * total_energy {
                break;
            }
        }
        if n > 1 && out.last().map(|(idx, _)| *idx) != Some((n - 1) as i64) {
            out.push(((n - 1) as i64, extract_fft_component(spectrum[n - 1], mode)));
        }
        Ok(out)
    } else {
        Ok(spectrum
            .into_iter()
            .enumerate()
            .map(|(i, c)| (i as i64, extract_fft_component(c, mode)))
            .collect())
    }
}

/// Frequency-domain brick-wall HighPass filter (`UDTFHighPass.java`).
///
/// `wpass` is the normalized cutoff frequency in `(0, 1)` (fraction of Nyquist frequency).
pub fn high_pass(points: &[(i64, f64)], wpass: f64) -> Result<Vec<(i64, f64)>> {
    if !(wpass > 0.0 && wpass < 1.0) {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("HighPass wpass must be in (0, 1), got {wpass}"),
        ));
    }
    let filtered_in: Vec<(i64, f64)> = points
        .iter()
        .copied()
        .filter(|(_, v)| v.is_finite())
        .collect();
    let n = filtered_in.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    let complex_in: Vec<Complex64> = filtered_in
        .iter()
        .map(|&(_, v)| Complex64::new(v, 0.0))
        .collect();
    let mut spec = fft_forward(&complex_in);

    // Match UDTFHighPass.java: zero bins 0..=m and (n - m)..n where m = floor(wpass * n / 2).
    let m = (wpass * (n as f64) / 2.0).floor() as usize;
    for bin in spec.iter_mut().take((m + 1).min(n)) {
        *bin = Complex64::default();
    }
    if m > 0 && n > m {
        for bin in spec.iter_mut().skip(n - m) {
            *bin = Complex64::default();
        }
    }

    let time_domain = fft_inverse(&spec);
    Ok(filtered_in
        .into_iter()
        .zip(time_domain)
        .map(|((t, _), c)| (t, c.re))
        .collect())
}

/// Frequency-domain brick-wall LowPass filter (`UDTFLowPass.java`).
///
/// `wpass` is the normalized cutoff frequency in `(0, 1)` (fraction of Nyquist frequency).
pub fn low_pass(points: &[(i64, f64)], wpass: f64) -> Result<Vec<(i64, f64)>> {
    if !(wpass > 0.0 && wpass < 1.0) {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("LowPass wpass must be in (0, 1), got {wpass}"),
        ));
    }
    let filtered_in: Vec<(i64, f64)> = points
        .iter()
        .copied()
        .filter(|(_, v)| v.is_finite())
        .collect();
    let n = filtered_in.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    let complex_in: Vec<Complex64> = filtered_in
        .iter()
        .map(|&(_, v)| Complex64::new(v, 0.0))
        .collect();
    let mut spec = fft_forward(&complex_in);

    // Match UDTFLowPass.java: zero bins m..=(n - m) where m = ceil(wpass * n / 2).
    let m = (wpass * (n as f64) / 2.0).ceil() as usize;
    if m < n {
        let end = (n - m).min(n - 1);
        if m <= end {
            for bin in &mut spec[m..=end] {
                *bin = Complex64::default();
            }
        }
    }

    let time_domain = fft_inverse(&spec);
    Ok(filtered_in
        .into_iter()
        .zip(time_domain)
        .map(|((t, _), c)| (t, c.re))
        .collect())
}

/// Cross-correlation between two series (`UDTFXCorr.java` + `CrossCorrelation.java`).
///
/// Produces `2 * L - 1` points `(lag_idx, correlation)` where `L = min(series1.len(), series2.len())`.
/// Non-finite (`NaN`) elements are ignored cleanly in each lag sum.
pub fn xcorr(series1: &[f64], series2: &[f64]) -> Vec<(i64, f64)> {
    let length = series1.len().min(series2.len());
    if length == 0 {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(2 * length - 1);
    let mut idx = 0i64;
    for shift in 1..=length {
        let mut corr = 0.0;
        for i in 0..shift {
            let a = series1[i];
            let b = series2[length - shift + i];
            if a.is_finite() && b.is_finite() {
                corr += a * b;
            }
        }
        out.push((idx, corr / (shift as f64)));
        idx += 1;
    }
    for shift in 1..length {
        let mut corr = 0.0;
        for i in 0..(length - shift) {
            let a = series1[shift + i];
            let b = series2[i];
            if a.is_finite() && b.is_finite() {
                corr += a * b;
            }
        }
        out.push((idx, corr / (length as f64)));
        idx += 1;
    }
    out
}

/// Parsed IoTDB signal-processing function call for Tree & Table SQL execution.
#[derive(Debug, Clone, PartialEq)]
pub enum SignalCall {
    Fft {
        series: String,
        mode: FftResultMode,
        compress: Option<f64>,
    },
    HighPass {
        series: String,
        wpass: f64,
    },
    LowPass {
        series: String,
        wpass: f64,
    },
    XCorr {
        series1: String,
        series2: String,
    },
}

fn strip_quotes(s: &str) -> &str {
    let t = s.trim();
    t.strip_prefix('\'')
        .and_then(|x| x.strip_suffix('\''))
        .or_else(|| t.strip_prefix('"').and_then(|x| x.strip_suffix('"')))
        .or_else(|| t.strip_prefix('`').and_then(|x| x.strip_suffix('`')))
        .unwrap_or(t)
}

fn split_top_level_args(s: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut cur = String::new();
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    for ch in s.chars() {
        if let Some(q) = quote {
            cur.push(ch);
            if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '\'' | '"' | '`' => {
                quote = Some(ch);
                cur.push(ch);
            }
            '(' => {
                depth += 1;
                cur.push(ch);
            }
            ')' => {
                depth = depth.saturating_sub(1);
                cur.push(ch);
            }
            ',' if depth == 0 => {
                args.push(cur.trim().to_string());
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    let tail = cur.trim();
    if !tail.is_empty() {
        args.push(tail.to_string());
    }
    args
}

fn parse_named_or_positional_param(arg: &str) -> (Option<String>, String) {
    if let Some((k, v)) = arg.split_once('=') {
        (
            Some(strip_quotes(k).to_ascii_lowercase()),
            strip_quotes(v).to_string(),
        )
    } else {
        (None, strip_quotes(arg).to_string())
    }
}

/// Parses a single signal UDF expression such as:
/// - `FFT(s1)` / `FFT(s1, 'result'='abs', 'compress'='0.95')`
/// - `HIGHPASS(s1, 'wpass'='0.3')` / `HIGHPASS(s1, 0.3)`
/// - `LOWPASS(s1, 'wpass'='0.3')` / `LOWPASS(s1, 0.3)`
/// - `XCORR(s1, s2)`
pub fn parse_signal_call(expr: &str) -> Result<Option<SignalCall>> {
    let trimmed = expr.trim();
    let Some(open) = trimmed.find('(') else {
        return Ok(None);
    };
    if !trimmed.ends_with(')') {
        return Ok(None);
    }
    let func = trimmed[..open].trim().to_ascii_lowercase();
    if !matches!(func.as_str(), "fft" | "highpass" | "lowpass" | "xcorr") {
        return Ok(None);
    }
    let inner = &trimmed[open + 1..trimmed.len() - 1];
    let args = split_top_level_args(inner);

    match func.as_str() {
        "fft" => {
            if args.is_empty() {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "FFT requires at least 1 input series argument",
                ));
            }
            let series = strip_quotes(&args[0]).to_string();
            let mut mode = FftResultMode::Abs;
            let mut compress = None;
            for arg in &args[1..] {
                let (k_opt, v) = parse_named_or_positional_param(arg);
                match k_opt.as_deref() {
                    Some("result") => mode = FftResultMode::parse(&v)?,
                    Some("compress") => {
                        let c = v.parse::<f64>().map_err(|_| {
                            IoTDBError::status(
                                TSStatusCode::IllegalParameter,
                                format!("invalid FFT compress value '{v}'"),
                            )
                        })?;
                        compress = Some(c);
                    }
                    Some("method") => {
                        if !v.eq_ignore_ascii_case("uniform")
                            && !v.eq_ignore_ascii_case("nonuniform")
                        {
                            return Err(IoTDBError::status(
                                TSStatusCode::IllegalParameter,
                                format!("FFT method must be 'uniform' or 'nonuniform', got '{v}'"),
                            ));
                        }
                    }
                    None => {
                        if let Ok(m) = FftResultMode::parse(&v) {
                            mode = m;
                        } else if let Ok(c) = v.parse::<f64>() {
                            compress = Some(c);
                        } else {
                            return Err(IoTDBError::status(
                                TSStatusCode::IllegalParameter,
                                format!("unrecognized FFT parameter '{arg}'"),
                            ));
                        }
                    }
                    Some(other) => {
                        return Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("unsupported FFT parameter '{other}'"),
                        ));
                    }
                }
            }
            Ok(Some(SignalCall::Fft {
                series,
                mode,
                compress,
            }))
        }
        "highpass" | "lowpass" => {
            if args.len() < 2 {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("{func} requires input series and 'wpass' cutoff in (0, 1)"),
                ));
            }
            let series = strip_quotes(&args[0]).to_string();
            let mut wpass_opt = None;
            for arg in &args[1..] {
                let (k_opt, v) = parse_named_or_positional_param(arg);
                match k_opt.as_deref() {
                    Some("wpass") | None => {
                        let w = v.parse::<f64>().map_err(|_| {
                            IoTDBError::status(
                                TSStatusCode::IllegalParameter,
                                format!("invalid {func} wpass value '{v}'"),
                            )
                        })?;
                        wpass_opt = Some(w);
                    }
                    Some(other) => {
                        return Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("unsupported {func} parameter '{other}'"),
                        ));
                    }
                }
            }
            let wpass = wpass_opt.ok_or_else(|| {
                IoTDBError::status(TSStatusCode::IllegalParameter, "missing wpass parameter")
            })?;
            if !(wpass > 0.0 && wpass < 1.0) {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("{func} wpass must be in (0, 1), got {wpass}"),
                ));
            }
            if func == "highpass" {
                Ok(Some(SignalCall::HighPass { series, wpass }))
            } else {
                Ok(Some(SignalCall::LowPass { series, wpass }))
            }
        }
        "xcorr" => {
            if args.len() != 2 {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "XCorr requires exactly 2 input series arguments",
                ));
            }
            Ok(Some(SignalCall::XCorr {
                series1: strip_quotes(&args[0]).to_string(),
                series2: strip_quotes(&args[1]).to_string(),
            }))
        }
        _ => Ok(None),
    }
}
